#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::header::{
    ACCEPT, AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, WWW_AUTHENTICATE,
};
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_auth::{
    DigestAlgorithm, DigestQop, UserPassEntry, compute_digest_response, format_digest_ha1_entry,
};
use crust_fdsnws::config::{ArchiveConfig, FdsnwsConfig, IndexConfig};
use crust_fdsnws::dataselect::archive::compute_hot_window;
use crust_fdsnws::dataselect::hot::{HotWaveformCache, build_seedlink_stream_configs};
use crust_fdsnws::dataselect::{
    DataselectSelection, build_dataselect_selections, extract_record_quality,
    spawn_hot_cache_consumer,
};
use crust_fdsnws::error::current_utc_nstime;
use crust_fdsnws::index::{
    AvailabilityIndexDriver, ResolvedArchiveRoot, SpanQuery, SqlAvailabilityIndexDriver,
    decode_timeindex, lookup_timeindex_offset, reconcile_all_archives,
};
use crust_fdsnws::request::{ChannelFilter, RequestOptions, ServiceKind};
use crust_fdsnws::runtime::FdsnwsState;
use crust_fdsnws::server::{ListenerContext, build_router, serve_http};
use crust_mseed::{
    Encoding, NsTime, PackOptions, SampleSlice, SourceId, Subseconds, TimeFormat, pack_v2, pack_v3,
    parse_record,
};
use crust_slink_proto::{
    HelloResponse, ProtocolVersion, ServerAction, ServerPhase, ServerSession, V3Frame, V4Frame,
    encode_packet_for_protocol, try_read_command_line,
};
use http_body_util::BodyExt;
use serde_json::json;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower::ServiceExt;

async fn read_body_bytes(body: Body) -> Vec<u8> {
    body.collect()
        .await
        .expect("collect response body")
        .to_bytes()
        .to_vec()
}

async fn read_body_string(body: Body) -> String {
    String::from_utf8(read_body_bytes(body).await).expect("valid utf-8 body")
}

fn parse_all_mseed_records(mut bytes: &[u8]) -> Vec<(u8, String, i64, u32, char, Vec<i32>)> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let rec = parse_record(bytes).expect("valid miniSEED record in response");
        let ver = rec.header.format_version;
        let sid = rec.header.source_id.as_urn();
        let start_ns = rec.header.start_time.as_nanos();
        let count = rec.header.sample_count;
        let quality = extract_record_quality(&rec.header)
            .chars()
            .next()
            .unwrap_or('D');
        let samples = match rec.decode_samples().expect("decode samples") {
            crust_mseed::DecodedSamples::I32(v) => v,
            other => panic!("expected I32 samples, got {other:?}"),
        };
        out.push((ver, sid, start_ns, count, quality, samples));
        bytes = &bytes[rec.header.record_len..];
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn make_v2_records_with_offset(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    quality: char,
    start_ns: NsTime,
    sample_rate: f64,
    sample_count: usize,
    sample_base: i32,
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let mut opts = PackOptions::new(sid, start_ns, sample_rate);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let samples: Vec<i32> = (0..sample_count).map(|i| sample_base + i as i32).collect();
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
fn make_v3_record_with_offset(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    quality: &str,
    start_ns: NsTime,
    sample_rate: f64,
    sample_count: usize,
    sample_base: i32,
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let mut opts = PackOptions::new(sid, start_ns, sample_rate);
    opts.encoding = Encoding::Int32;
    opts.record_len = 4096;
    opts.extra_json = Some(json!({ "FDSN": { "DataQuality": quality } }));
    let samples: Vec<i32> = (0..sample_count).map(|i| sample_base + i as i32).collect();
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

fn build_digest_auth_header(
    www_authenticate: &str,
    username: &str,
    password: &str,
    method: &str,
    uri: &str,
) -> String {
    let params = parse_digest_challenge_params(www_authenticate);
    let realm = params.get("realm").unwrap();
    let nonce = params.get("nonce").unwrap();
    let opaque = params.get("opaque").cloned().unwrap_or_default();
    let alg = match params.get("algorithm").map(String::as_str) {
        Some("MD5") => DigestAlgorithm::Md5,
        _ => DigestAlgorithm::Sha256,
    };
    let cnonce = "deadbeefcafebabe";
    // A real client counts up; the server accepts each (nonce, nc) once.
    static NC: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);
    let nc = format!(
        "{:08x}",
        NC.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let ha1 = crust_auth::compute_digest_ha1(alg, username, realm, password);
    let response = compute_digest_response(
        alg,
        &ha1,
        method,
        uri,
        nonce,
        Some(DigestQop {
            qop: "auth",
            nc: &nc,
            cnonce,
        }),
    );
    format!(
        "Digest username=\"{username}\", realm=\"{realm}\", nonce=\"{nonce}\", uri=\"{uri}\", algorithm={}, qop=auth, nc={nc}, cnonce=\"{cnonce}\", response=\"{response}\", opaque=\"{opaque}\"",
        alg.as_rfc_str()
    )
}

fn parse_digest_challenge_params(header: &str) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    let rest = header.strip_prefix("Digest ").unwrap_or(header);
    for part in rest.split(',') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().trim_matches('"').to_string();
            map.insert(key, val);
        }
    }
    map
}

async fn setup_indexed_state(
    dir: &TempDir,
    mut cfg: FdsnwsConfig,
) -> (Arc<FdsnwsState>, Arc<dyn AvailabilityIndexDriver>) {
    let archive_dir = dir.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();
    cfg.archives = vec![ArchiveConfig {
        name: "default".to_string(),
        layout: "sds".to_string(),
        path: "archive".to_string(),
        template: String::new(),
    }];
    cfg.index = IndexConfig {
        database_url: format!("sqlite://{}", dir.path().join("avail.db").display()),
        subindex_secs: cfg.index.subindex_secs,
        sweep_interval_secs: 60,
        watch_enabled: false,
        read_pool_size: 4,
        ..IndexConfig::default()
    };

    let driver_impl = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(dir.path()))
        .await
        .unwrap();
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);
    let roots = ResolvedArchiveRoot::from_configs(&cfg.archives, Some(dir.path()));
    reconcile_all_archives(&driver, &roots, cfg.index.subindex_secs)
        .await
        .unwrap();

    let state =
        FdsnwsState::with_archive_base_dir(cfg, Arc::clone(&driver), dir.path().to_path_buf())
            .unwrap();
    (state, driver)
}

async fn spawn_mock_seedlink_server(
    packets: Vec<(String, u64, Vec<u8>)>,
) -> (String, tokio::task::JoinHandle<()>) {
    spawn_mock_seedlink_server_rejecting(packets, Vec::new(), false).await
}

/// Like [`spawn_mock_seedlink_server`], but answers `ERROR` to the `STATION` of each id in
/// `rejected`. With `drop_first`, nothing is refused until the first transfer was cut before
/// `END`, so the stations are only refused on the reconnect.
async fn spawn_mock_seedlink_server_rejecting(
    packets: Vec<(String, u64, Vec<u8>)>,
    rejected: Vec<String>,
    drop_first: bool,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("slink://{addr}");

    let handle = tokio::spawn(async move {
        let cut_next = Arc::new(std::sync::atomic::AtomicBool::new(drop_first));
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let pkts = packets.clone();
            let rejected = rejected.clone();
            let cut_next = Arc::clone(&cut_next);
            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let hello = HelloResponse {
                    software: "SEEDLINK v4.0 (crust-mock)".to_string(),
                    organization: "SeedCrustTest".to_string(),
                    capabilities: vec![
                        "SLPROTO:4.0".to_string(),
                        "SLPROTO:3.1".to_string(),
                        "CAP".to_string(),
                    ],
                };

                loop {
                    while try_read_command_line(&buf).is_none() {
                        let Ok(n) = socket.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }

                    while let Some((line_bytes, _, consumed)) = try_read_command_line(&buf) {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        // A refused STATION never creates a server slot, as on a real server.
                        let refused = line
                            .split_ascii_whitespace()
                            .nth(1)
                            .is_some_and(|id| rejected.iter().any(|r| r == id));
                        let actions = if refused
                            && line.starts_with("STATION")
                            && !cut_next.load(std::sync::atomic::Ordering::SeqCst)
                        {
                            vec![ServerAction::SendReply(
                                crust_slink_proto::ServerReply::Error {
                                    code: Some(crust_slink_proto::V4ErrorCode::Arguments),
                                    message: Some("unknown station".to_string()),
                                    extended: None,
                                },
                            )]
                        } else {
                            session.handle_command(&line)
                        };
                        for action in actions {
                            match action {
                                ServerAction::SendHello => {
                                    let _ = socket.write_all(hello.to_wire().as_bytes()).await;
                                }
                                ServerAction::SendReply(reply) => {
                                    let wire = match session.protocol {
                                        ProtocolVersion::V4_0 => reply.to_wire_v4(),
                                        ProtocolVersion::V3_1 => reply.to_wire_v3(),
                                    };
                                    let _ = socket.write_all(wire.as_bytes()).await;
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    for (station_id, seq, raw_rec) in &pkts {
                                        let hdr = crust_mseed::parse_header(raw_rec).unwrap();
                                        let dt = extract_record_quality(&hdr)
                                            .chars()
                                            .next()
                                            .unwrap_or('D');
                                        if session.matches_packet(station_id, &hdr.source_id, dt)
                                            && let Ok(encoded) = encode_packet_for_protocol(
                                                session.protocol,
                                                *seq,
                                                station_id,
                                                raw_rec,
                                            )
                                        {
                                            for frame in encoded {
                                                let _ = socket.write_all(&frame.bytes).await;
                                            }
                                        }
                                    }
                                    if cut_next.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                        return;
                                    }
                                    if fetch_only {
                                        let end_bytes = match session.protocol {
                                            ProtocolVersion::V4_0 => V4Frame::End.encode().unwrap(),
                                            ProtocolVersion::V3_1 => V3Frame::End.encode().unwrap(),
                                        };
                                        let _ = socket.write_all(&end_bytes).await;
                                        let _ = socket.flush().await;
                                        session.phase = ServerPhase::Closed;
                                        return;
                                    }
                                    let _ = socket.flush().await;
                                    while let Ok(n) = socket.read(&mut tmp).await {
                                        if n == 0 {
                                            break;
                                        }
                                    }
                                    return;
                                }
                                ServerAction::Close => return,
                                _ => {}
                            }
                        }
                    }
                }
            });
        }
    });

    (url, handle)
}

#[tokio::test]
async fn dataselect_byte_range_seek_multi_hour_sds_and_miniseed3_repacking() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Create 3+ hours of miniSEED v2 records in one daily SDS file (1 record per 10 min, 100 samples @ 10Hz).
    let base_ns = NsTime::parse_str("2024-03-01T00:00:00Z").unwrap();
    let mut multi_hour_bytes = Vec::new();
    for step in 0..20 {
        let t = NsTime(base_ns.as_nanos() + step * 600 * 1_000_000_000);
        let rec = make_v2_records_with_offset(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'D',
            t,
            10.0,
            100,
            (step as i32) * 1000,
        );
        multi_hour_bytes.extend_from_slice(&rec);
    }
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "061",
        &multi_hour_bytes,
    );

    // Also store a miniSEED v3 record in SDS for v3->v2 and v3->v3 testing.
    let v3_start = NsTime::parse_str("2024-03-02T00:00:00Z").unwrap();
    let v3_rec = make_v3_record_with_offset("IU", "HRV", "", "BHZ", "Q", v3_start, 10.0, 120, 7700);
    write_sds_file(&archive_dir, "IU", "HRV", "", "BHZ", "2024", "062", &v3_rec);

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.index.subindex_secs = 3600;
    cfg.services.allow_miniseed3 = true;

    let (state, driver) = setup_indexed_state(&dir, cfg).await;

    // Verify sparse timeindex_blob has multiple entries across the 3+ hour section.
    let secs = driver.query_sections(&SpanQuery::default()).await.unwrap();
    let anmo_sec = secs.iter().find(|s| s.section.station == "ANMO").unwrap();
    let blob = anmo_sec.section.timeindex_blob.as_deref().unwrap();
    let anchors = decode_timeindex(blob);
    assert!(
        anchors.len() >= 3,
        "expected >= 3 hourly anchors, got {}",
        anchors.len()
    );
    let target_t = NsTime::parse_str("2024-03-01T02:20:00Z").unwrap();
    let seek_off = lookup_timeindex_offset(blob, target_t.as_nanos()).unwrap();
    assert!(seek_off > 0, "expected positive byte-range seek offset");

    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // 1. Query narrow window in hour 3 via byte-range seek -> exact 2 records (02:20 and 02:30)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&starttime=2024-03-01T02:20:00Z&endtime=2024-03-01T02:30:05Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );
    let disp = resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(disp.starts_with("attachment; filename=\"crust-fdsnws-"));
    assert!(disp.ends_with(".mseed\""));

    let parsed = parse_all_mseed_records(&read_body_bytes(resp.into_body()).await);
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].0, 2);
    assert_eq!(parsed[0].5[0], 14_000); // step 14 = 140 min = 02:20:00
    assert_eq!(parsed[1].5[0], 15_000); // step 15 = 150 min = 02:30:00

    // 2. Default format=miniseed repacks archived miniSEED v3 -> v2
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV&loc=--&cha=BHZ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );
    let repacked_v2 = parse_all_mseed_records(&read_body_bytes(resp.into_body()).await);
    assert_eq!(repacked_v2.len(), 1);
    assert_eq!(repacked_v2[0].0, 2);
    assert_eq!(repacked_v2[0].1, "FDSN:IU_HRV__B_H_Z");
    assert_eq!(repacked_v2[0].4, 'Q');
    assert_eq!(repacked_v2[0].5.len(), 120);
    assert_eq!(repacked_v2[0].5[0], 7700);

    // 3. Opt-in miniSEED3 via format=miniseed3 and Accept: application/vnd.fdsn.mseed3
    let resp_fmt = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime=2024-03-01T00:00:00Z&endtime=2024-03-01T00:00:05Z&format=miniseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_fmt.status(), StatusCode::OK);
    assert_eq!(
        resp_fmt.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed3"
    );
    let disp3 = resp_fmt
        .headers()
        .get(CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(disp3.ends_with(".mseed3\""));
    let v3_out = parse_all_mseed_records(&read_body_bytes(resp_fmt.into_body()).await);
    assert_eq!(v3_out.len(), 1);
    assert_eq!(v3_out[0].0, 3);
    assert_eq!(v3_out[0].5[0], 0);

    // Accept header without explicit format= yields miniSEED3
    let resp_acc = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV")
                .header(ACCEPT, "application/vnd.fdsn.mseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_acc.status(), StatusCode::OK);
    assert_eq!(
        resp_acc.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed3"
    );
    let v3_direct = parse_all_mseed_records(&read_body_bytes(resp_acc.into_body()).await);
    assert_eq!(v3_direct[0].0, 3);

    // Explicit format=miniseed overrides Accept: application/vnd.fdsn.mseed3
    let resp_override = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV&format=miniseed")
                .header(ACCEPT, "application/vnd.fdsn.mseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_override.status(), StatusCode::OK);
    assert_eq!(
        resp_override.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );

    // Disabling allow_miniseed3 rejects format=miniseed3 (400) and ignores Accept
    let mut no_ms3 = state.snapshot().config.clone();
    no_ms3.services.allow_miniseed3 = false;
    state.update_config(no_ms3).unwrap();

    let resp_400 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV&format=miniseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_400.status(), StatusCode::BAD_REQUEST);

    let resp_fallback = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV")
                .header(ACCEPT, "application/vnd.fdsn.mseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_fallback.status(), StatusCode::OK);
    assert_eq!(
        resp_fallback.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );
}

#[tokio::test]
async fn dataselect_quality_minimumlength_longestonly_and_post() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Channel 1: IU.ANMO.00.BHZ spans across midnight 2024.001 -> 2024.002 (60s + 60s = 120s contiguous @ 1Hz)
    let d1_t = NsTime::parse_str("2024-01-01T23:59:00Z").unwrap();
    let d2_t = NsTime::parse_str("2024-01-02T00:00:00Z").unwrap();
    let r1 = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', d1_t, 1.0, 60, 100);
    let r2 = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', d2_t, 1.0, 60, 200);
    write_sds_file(&archive_dir, "IU", "ANMO", "00", "BHZ", "2024", "001", &r1);
    write_sds_file(&archive_dir, "IU", "ANMO", "00", "BHZ", "2024", "002", &r2);

    // Channel 2: IU.ANMO.--.BHN has 10s quality R + two equal-length 60s quality Q segments (01:00 and 02:00)
    let n_short = NsTime::parse_str("2024-01-02T00:30:00Z").unwrap();
    let n_tie1 = NsTime::parse_str("2024-01-02T01:00:00Z").unwrap();
    let n_tie2 = NsTime::parse_str("2024-01-02T02:00:00Z").unwrap();
    let mut bhn_bytes = Vec::new();
    bhn_bytes.extend_from_slice(&make_v2_records_with_offset(
        "IU", "ANMO", "", "BHN", 'R', n_short, 1.0, 10, 300,
    ));
    bhn_bytes.extend_from_slice(&make_v2_records_with_offset(
        "IU", "ANMO", "", "BHN", 'Q', n_tie1, 1.0, 60, 400,
    ));
    bhn_bytes.extend_from_slice(&make_v2_records_with_offset(
        "IU", "ANMO", "", "BHN", 'Q', n_tie2, 1.0, 60, 500,
    ));
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "",
        "BHN",
        "2024",
        "002",
        &bhn_bytes,
    );

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    // quality=B includes D, R, and Q
    let resp_b = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&quality=B")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_b.status(), StatusCode::OK);
    let recs_b = parse_all_mseed_records(&read_body_bytes(resp_b.into_body()).await);
    assert_eq!(recs_b.len(), 5);

    // Explicit quality=R returns ONLY the R segment
    let resp_r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&quality=R")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_r.status(), StatusCode::OK);
    let recs_r = parse_all_mseed_records(&read_body_bytes(resp_r.into_body()).await);
    assert_eq!(recs_r.len(), 1);
    assert_eq!(recs_r[0].4, 'R');
    assert_eq!(recs_r[0].5[0], 300);

    // minimumlength=90 keeps only the 120s cross-day contiguous BHZ segment (drops 10s & 60s BHN)
    let resp_min = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&minimumlength=90")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_min.status(), StatusCode::OK);
    let recs_min = parse_all_mseed_records(&read_body_bytes(resp_min.into_body()).await);
    assert_eq!(recs_min.len(), 2);
    assert!(recs_min.iter().all(|r| r.1 == "FDSN:IU_ANMO_00_B_H_Z"));

    // longestonly=true on BHN with tied 60s segments picks earliest-start (01:00 -> sample_base 400)
    let resp_long = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&loc=--&cha=BHN&longestonly=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_long.status(), StatusCode::OK);
    let recs_long = parse_all_mseed_records(&read_body_bytes(resp_long.into_body()).await);
    assert_eq!(recs_long.len(), 1);
    assert_eq!(recs_long[0].5[0], 400);

    // POST with 5-token + 6-token lines, `--` empty location, and wildcards
    let post_body = "\
# comment line
quality=B
IU ANM? -- BH? 2024-01-02T00:29:00Z 2024-01-02T00:31:00Z
IU ANMO 00 BHZ 2024-01-02T00:00:00Z
";
    let resp_post = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/query")
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_post.status(), StatusCode::OK);
    let recs_post = parse_all_mseed_records(&read_body_bytes(resp_post.into_body()).await);
    assert_eq!(recs_post.len(), 2);
    assert_eq!(recs_post[0].5[0], 300);
    assert_eq!(recs_post[1].5[0], 200);
}

#[tokio::test]
async fn dataselect_hot_cold_stitching_dedup_gap_and_hot_cache() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Anchor timestamps relative to current UTC time so realtime_gap_secs works cleanly.
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let t0 = NsTime(sec_align - 120 * 1_000_000_000); // now - 120s
    let t1_overlap = NsTime(sec_align - 90 * 1_000_000_000); // now - 90s
    let t2_hot = NsTime(sec_align - 60 * 1_000_000_000); // now - 60s
    let t3_recent = NsTime(sec_align - 10 * 1_000_000_000); // now - 10s (inside 30s gap)

    // Cold archive: v2 at t0 (base 100), v3 at t1_overlap (base 200, archival!)
    let cold_p1 = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t0, 1.0, 10, 100);
    let cold_p2 =
        make_v3_record_with_offset("IU", "ANMO", "00", "BHZ", "D", t1_overlap, 1.0, 10, 200);
    let mut cold_bytes = Vec::new();
    cold_bytes.extend_from_slice(&cold_p1);
    cold_bytes.extend_from_slice(&cold_p2);

    let (y, yday, _, _, _, _) = t0.to_yday_hms_ns().unwrap();
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        &format!("{y:04}"),
        &format!("{yday:03}"),
        &cold_bytes,
    );

    // Mock SeedLink server holds:
    // - overlapping packet at t1_overlap as v2 with sentinel sample_base 9999 (MUST lose to archival v3!)
    // - live tail packet at t2_hot (base 300)
    // - very recent packet at t3_recent (base 400)
    let sl_overlap_v2 =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t1_overlap, 1.0, 10, 9999);
    let sl_tail = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t2_hot, 1.0, 10, 300);
    let sl_recent =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t3_recent, 1.0, 10, 400);

    let (seedlink_url, server_handle) = spawn_mock_seedlink_server(vec![
        ("IU_ANMO".to_string(), 1, sl_overlap_v2.clone()),
        ("IU_ANMO".to_string(), 2, sl_tail.clone()),
        ("IU_ANMO".to_string(), 3, sl_recent.clone()),
    ])
    .await;

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.realtime_gap_secs = 0;
    cfg.realtime.hot_cache_secs = 0;
    cfg.realtime.io_timeout_secs = 5;

    let (state, _) = setup_indexed_state(&dir, cfg.clone()).await;
    let indexed_cfg = state.snapshot().config.clone();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    let start_iso = NsTime(t0.as_nanos() - 5_000_000_000)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap();
    let end_iso = NsTime(sec_align + 5_000_000_000)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap();

    // 1. On-demand SeedLink TIME stitching: archival v3->v2 wins on t1_overlap (200, NOT 9999!) + live tail (300, 400)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime={start_iso}&endtime={end_iso}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let recs = parse_all_mseed_records(&read_body_bytes(resp.into_body()).await);
    assert_eq!(recs.len(), 4);
    let bases: Vec<i32> = recs.iter().map(|r| r.5[0]).collect();
    assert_eq!(bases, vec![100, 200, 300, 400]);

    // 2. realtime_gap_secs=30 caps hot & archive tail newer than now - 30s (drops t3_recent base 400)
    let mut gap_cfg = indexed_cfg.clone();
    gap_cfg.realtime.realtime_gap_secs = 30;
    state.update_config(gap_cfg).unwrap();

    let resp_gap = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime={start_iso}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_gap.status(), StatusCode::OK);
    let recs_gap = parse_all_mseed_records(&read_body_bytes(resp_gap.into_body()).await);
    let gap_bases: Vec<i32> = recs_gap.iter().map(|r| r.5[0]).collect();
    assert_eq!(gap_bases, vec![100, 200, 300]);

    // 3. HotWaveformCache mode (hot_cache_secs > 0) + eviction check
    let cache = Arc::new(HotWaveformCache::new(90));
    cache.insert_record(&sl_overlap_v2);
    cache.insert_record(&sl_tail);
    cache.insert_record(&sl_recent);
    assert_eq!(cache.len(), 3);
    state.set_hot_cache(Some(Arc::clone(&cache)));

    let mut cache_cfg = indexed_cfg.clone();
    cache_cfg.realtime.hot_cache_secs = 90;
    cache_cfg.realtime.realtime_gap_secs = 0;
    state.update_config(cache_cfg).unwrap();

    let resp_cache = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime={start_iso}&endtime={end_iso}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_cache.status(), StatusCode::OK);
    let recs_cache = parse_all_mseed_records(&read_body_bytes(resp_cache.into_body()).await);
    let cache_bases: Vec<i32> = recs_cache.iter().map(|r| r.5[0]).collect();
    assert_eq!(cache_bases, vec![100, 200, 300, 400]);

    // Clock-skewed future packet (+200s data time) must NOT poison healthy cache entries,
    // while advancing wall-clock now_ns past retention_ns evicts expired entries (down to 0).
    let future_pkt = make_v2_records_with_offset(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        NsTime(sec_align + 200 * 1_000_000_000),
        1.0,
        10,
        500,
    );
    cache.insert_record(&future_pkt);
    assert_eq!(
        cache.len(),
        4,
        "skewed future data timestamp must not evict healthy cache entries"
    );

    let later_now_ns = current_utc_nstime().as_nanos() + 120 * 1_000_000_000;
    let later_pkt = make_v2_records_with_offset(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        NsTime(sec_align + 220 * 1_000_000_000),
        1.0,
        10,
        600,
    );
    cache.insert_record_at(&later_pkt, later_now_ns);
    assert_eq!(
        cache.len(),
        1,
        "expired older entries must be evicted once received_ns exceeds retention"
    );
    let expired_q = cache.query_at(
        &state.snapshot(),
        None,
        &[DataselectSelection {
            channel: None,
            start_ns: None,
            end_ns: None,
            eff_end_ns: None,
        }],
        &["D".to_string()],
        later_now_ns + 120 * 1_000_000_000,
    );
    assert!(
        expired_q.records.is_empty(),
        "query_at must filter out expired entries"
    );

    // 4. Unreachable SeedLink endpoint still serves cold archival data cleanly
    state.set_hot_cache(None);
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);

    let mut down_cfg = indexed_cfg;
    down_cfg.realtime.seedlink_url = format!("slink://127.0.0.1:{dead_port}");
    down_cfg.realtime.io_timeout_secs = 1;
    state.update_config(down_cfg).unwrap();

    let resp_fallback = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime={start_iso}&endtime={end_iso}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_fallback.status(), StatusCode::OK);
    let recs_cold_only = parse_all_mseed_records(&read_body_bytes(resp_fallback.into_body()).await);
    let cold_bases: Vec<i32> = recs_cold_only.iter().map(|r| r.5[0]).collect();
    assert_eq!(cold_bases, vec![100, 200]);

    server_handle.abort();
}

#[tokio::test]
async fn dataselect_auth_restricted_403_limits_413_503_and_204_hygiene() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    let t0 = NsTime::parse_str("2024-06-01T00:00:00Z").unwrap();
    let open_bytes = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t0, 10.0, 200, 10);
    let priv_bytes =
        make_v2_records_with_offset("XX", "PRIV1", "00", "BHZ", 'D', t0, 10.0, 200, 50);
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "153",
        &open_bytes,
    );
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV1",
        "00",
        "BHZ",
        "2024",
        "153",
        &priv_bytes,
    );

    let jwt_secret = "dataselect-jwt-secret-0123456789abcdef";
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.restricted_stations = vec!["XX.*".to_string()];
    cfg.auth.jwt_hs256_secret = jwt_secret.to_string();
    cfg.auth.eida_auth_enabled = true;
    cfg.auth.eida_hmac_secret = "dataselect-eida-hmac-0123456789abcdef".to_string();
    cfg.auth.users = vec![
        UserPassEntry {
            username: "alice".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "alice",
                "fdsnws",
                "alice-pw",
            ),
            allow_stations: vec!["IU.*".to_string()],
        },
        UserPassEntry {
            username: "bob".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "bob",
                "fdsnws",
                "bob-pw",
            ),
            allow_stations: vec!["XX.PRIV1".to_string()],
        },
    ];
    cfg.limits.max_concurrent_dataselect = 1;
    cfg.limits.retry_after_secs = 7;

    let (state, _) = setup_indexed_state(&dir, cfg.clone()).await;
    let indexed_cfg = state.snapshot().config.clone();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // 1. Unauthenticated /query on restricted channel with data -> 403 Forbidden
    let resp_403_anon = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=XX&sta=PRIV1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_403_anon.status(), StatusCode::FORBIDDEN);

    // 2. Unauthenticated /query on nonexistent station -> 204 No Content with zero content headers
    let resp_204 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=ZZ&sta=NONE")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_204.status(), StatusCode::NO_CONTENT);
    assert!(resp_204.headers().get(CONTENT_TYPE).is_none());
    assert!(resp_204.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(resp_204.headers().get(CONTENT_ENCODING).is_none());

    // nodata=404 -> 404 Not Found with FDSN 5-section error
    let resp_404 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=ZZ&sta=NONE&nodata=404")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);

    // 3. Authenticated Digest user alice (IU.*) denied XX.PRIV1 -> 403; bob (XX.PRIV1) allowed -> 200
    let uri_priv = "/fdsnws/dataselect/1/queryauth?net=XX&sta=PRIV1";
    let chal = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_priv)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chal.status(), StatusCode::UNAUTHORIZED);
    let www = chal
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let alice_hdr = build_digest_auth_header(&www, "alice", "alice-pw", "GET", uri_priv);
    let resp_alice = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_priv)
                .header(AUTHORIZATION, alice_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_alice.status(), StatusCode::FORBIDDEN);

    let bob_hdr = build_digest_auth_header(&www, "bob", "bob-pw", "GET", uri_priv);
    let resp_bob = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_priv)
                .header(AUTHORIZATION, bob_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_bob.status(), StatusCode::OK);
    let bob_recs = parse_all_mseed_records(&read_body_bytes(resp_bob.into_body()).await);
    assert_eq!(bob_recs.len(), 2);
    assert_eq!(bob_recs[0].5[0], 50);

    // 4. Bearer JWT + EIDA Auth Bridge roundtrip on /queryauth
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let jwt = sign_hs256_jwt(
        jwt_secret,
        "eida@example.org",
        &["XX.PRIV1"],
        now_secs + 600,
    );
    let resp_jwt = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_priv)
                .header(AUTHORIZATION, format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_jwt.status(), StatusCode::OK);
    let jwt_recs = parse_all_mseed_records(&read_body_bytes(resp_jwt.into_body()).await);
    assert_eq!(jwt_recs.len(), 2);

    let eida_exchange = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::from(jwt))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(eida_exchange.status(), StatusCode::OK);
    let creds = read_body_string(eida_exchange.into_body()).await;
    let (eida_user, eida_pass) = creds.trim().split_once(':').unwrap();
    let eida_hdr = build_digest_auth_header(&www, eida_user, eida_pass, "GET", uri_priv);
    let resp_eida = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_priv)
                .header(AUTHORIZATION, eida_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_eida.status(), StatusCode::OK);
    let eida_recs = parse_all_mseed_records(&read_body_bytes(resp_eida.into_body()).await);
    assert_eq!(eida_recs.len(), 2);

    // 5. dataselect_max_bytes -> 413 Payload Too Large citing the limit
    let mut small_limit_cfg = indexed_cfg.clone();
    small_limit_cfg.limits.dataselect_max_bytes = 512;
    state.update_config(small_limit_cfg).unwrap();

    let resp_413 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_413.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let err_413 = read_body_string(resp_413.into_body()).await;
    assert!(err_413.contains("512"));

    // Restore normal max_bytes and test 503 + Retry-After when max_concurrent_dataselect=1 is saturated
    state.update_config(indexed_cfg).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv_state = Arc::clone(&state);
    let srv_handle = tokio::spawn(async move {
        let _ = serve_http(listener, srv_state, shutdown_rx).await;
    });

    // Acquire the single concurrency permit directly to simulate an active long-running stream
    let held_permit = Arc::clone(&state.snapshot().dataselect_semaphore)
        .try_acquire_owned()
        .unwrap();

    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(
        b"GET /fdsnws/dataselect/1/query?net=IU&sta=ANMO HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    let mut raw_resp = Vec::new();
    tcp.read_to_end(&mut raw_resp).await.unwrap();
    let resp_text = String::from_utf8_lossy(&raw_resp);
    assert!(resp_text.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
    assert!(
        resp_text
            .to_ascii_lowercase()
            .contains("retry-after: 7\r\n")
    );
    assert!(resp_text.contains("Error 503: Service Unavailable"));

    drop(held_permit);

    // Once permit is released, the exact same request succeeds over TCP streaming!
    let mut tcp2 = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp2.write_all(
        b"GET /fdsnws/dataselect/1/query?net=IU&sta=ANMO HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    let mut raw_resp2 = Vec::new();
    tcp2.read_to_end(&mut raw_resp2).await.unwrap();
    let resp_head = String::from_utf8_lossy(&raw_resp2[..raw_resp2.len().min(256)]);
    assert!(resp_head.starts_with("HTTP/1.1 200 OK\r\n"));

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), srv_handle).await;
}

fn make_v3_record_with_pub_version(
    sid: SourceId,
    pub_version: u8,
    start_ns: NsTime,
    sample_rate: f64,
    sample_count: usize,
    sample_base: i32,
    record_len: usize,
) -> Vec<u8> {
    let mut opts = PackOptions::new(sid, start_ns, sample_rate);
    opts.encoding = Encoding::Int32;
    opts.record_len = record_len;
    opts.pub_version = pub_version;
    let samples: Vec<i32> = (0..sample_count).map(|i| sample_base + i as i32).collect();
    let (recs, packed) = pack_v3(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, sample_count);
    recs.into_iter().flatten().collect()
}

#[tokio::test]
async fn dataselect_seiscomp_test_dataselect_py_parity() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Port SeisComP/main@v7 test-dataselect.py scenario:
    // AM.R187C.00.EHZ (open) and AM.R0F05.00.EHZ (restricted) on 2019-08-02 (jday 214)
    let t_open_1 = NsTime::parse_str("2019-08-02T18:00:00Z").unwrap();
    let t_open_2 = NsTime::parse_str("2019-08-02T18:00:30Z").unwrap();
    let t_open_3 = NsTime::parse_str("2019-08-02T18:00:50Z").unwrap();
    let mut open_bytes = Vec::new();
    open_bytes.extend_from_slice(&make_v2_records_with_offset(
        "AM", "R187C", "00", "EHZ", 'D', t_open_1, 1.0, 20, 100,
    ));
    open_bytes.extend_from_slice(&make_v2_records_with_offset(
        "AM", "R187C", "00", "EHZ", 'D', t_open_2, 1.0, 10, 200,
    ));
    open_bytes.extend_from_slice(&make_v2_records_with_offset(
        "AM", "R187C", "00", "EHZ", 'D', t_open_3, 1.0, 10, 300,
    ));
    write_sds_file(
        &archive_dir,
        "AM",
        "R187C",
        "00",
        "EHZ",
        "2019",
        "214",
        &open_bytes,
    );

    let t_priv = NsTime::parse_str("2019-08-02T12:00:00Z").unwrap();
    let priv_bytes =
        make_v2_records_with_offset("AM", "R0F05", "00", "EHZ", 'D', t_priv, 1.0, 30, 900);
    write_sds_file(
        &archive_dir,
        "AM",
        "R0F05",
        "00",
        "EHZ",
        "2019",
        "214",
        &priv_bytes,
    );

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.restricted_stations = vec!["AM.R0F05".to_string()];
    cfg.auth.users = vec![UserPassEntry {
        username: "sysop".to_string(),
        password_hash: format_digest_ha1_entry(
            DigestAlgorithm::Sha256,
            "sysop",
            "fdsnws",
            "sysop-secret",
        ),
        allow_stations: vec!["AM.R0F05".to_string()],
    }];

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    // 1. Unauthenticated /query?station=R0F05 -> 403 text/plain
    let resp_403 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?station=R0F05")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_403.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        resp_403.headers().get(CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );

    // 2. Mixed open + restricted ?channel=EHZ -> 200 serving open AM.R187C ONLY
    let resp_mixed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?channel=EHZ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_mixed.status(), StatusCode::OK);
    assert_eq!(
        resp_mixed.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );
    let mixed_recs = parse_all_mseed_records(&read_body_bytes(resp_mixed.into_body()).await);
    assert_eq!(mixed_recs.len(), 3);
    assert!(mixed_recs.iter().all(|r| r.1 == "FDSN:AM_R187C_00_E_H_Z"));

    // 3. Windowed AM.R187C query
    let resp_win = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=AM&sta=R187C&loc=00&cha=EHZ&starttime=2019-08-02T18:00:30&endtime=2019-08-02T18:00:40")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_win.status(), StatusCode::OK);
    let win_recs = parse_all_mseed_records(&read_body_bytes(resp_win.into_body()).await);
    assert_eq!(win_recs.len(), 1);
    assert_eq!(win_recs[0].5[0], 200);

    // 4. Digest /queryauth for restricted AM.R0F05
    let uri_auth =
        "/fdsnws/dataselect/1/queryauth?network=AM&station=R0F05&starttime=2019-08-02T12:00:00";
    let chal = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chal.status(), StatusCode::UNAUTHORIZED);
    let www = chal
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let digest_hdr = build_digest_auth_header(&www, "sysop", "sysop-secret", "GET", uri_auth);
    let resp_auth = app
        .oneshot(
            Request::builder()
                .uri(uri_auth)
                .header(AUTHORIZATION, digest_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_auth.status(), StatusCode::OK);
    let auth_recs = parse_all_mseed_records(&read_body_bytes(resp_auth.into_body()).await);
    assert_eq!(auth_recs.len(), 1);
    assert_eq!(auth_recs[0].1, "FDSN:AM_R0F05_00_E_H_Z");
    assert_eq!(auth_recs[0].5[0], 900);
}

#[tokio::test]
async fn dataselect_time_boundaries_point_in_time_and_restricted_no_false_403() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // 10 samples @ 1 Hz starting at 00:01:00Z -> samples at 00:01:00..00:01:09, exclusive span end 00:01:10Z
    let t_start = NsTime::parse_str("2024-04-01T00:01:00Z").unwrap();
    let open_rec =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t_start, 1.0, 10, 100);
    let priv_rec =
        make_v2_records_with_offset("XX", "PRIV1", "00", "BHZ", 'D', t_start, 1.0, 10, 500);
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "092",
        &open_rec,
    );
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV1",
        "00",
        "BHZ",
        "2024",
        "092",
        &priv_rec,
    );

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.auth.restricted_stations = vec!["XX.*".to_string()];
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    // 1. starttime > endtime -> 400 Bad Request
    let resp_400 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime=2024-04-01T00:02:00Z&endtime=2024-04-01T00:01:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_400.status(), StatusCode::BAD_REQUEST);

    // 2. starttime == endtime (point-in-time) inside record -> 200 OK
    let resp_pit = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime=2024-04-01T00:01:05Z&endtime=2024-04-01T00:01:05Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_pit.status(), StatusCode::OK);
    assert_eq!(
        parse_all_mseed_records(&read_body_bytes(resp_pit.into_body()).await).len(),
        1
    );

    // 3. endtime == span.start_ns (sample 0 lies exactly at endtime) -> 200 OK on open, 403 on restricted
    let resp_end_eq_start = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime=2024-04-01T00:00:50Z&endtime=2024-04-01T00:01:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_end_eq_start.status(), StatusCode::OK);
    assert_eq!(
        parse_all_mseed_records(&read_body_bytes(resp_end_eq_start.into_body()).await).len(),
        1
    );

    let resp_priv_end_eq_start = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=XX&sta=PRIV1&starttime=2024-04-01T00:00:50Z&endtime=2024-04-01T00:01:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_priv_end_eq_start.status(), StatusCode::FORBIDDEN);

    // 4. starttime == span.end_ns (exclusive span end, no samples >= 00:01:10Z) -> 204, NOT 403 even on restricted!
    let resp_priv_start_eq_end = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=XX&sta=PRIV1&starttime=2024-04-01T00:01:10Z&endtime=2024-04-01T00:02:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_priv_start_eq_end.status(), StatusCode::NO_CONTENT);

    // 5. Short restricted span (10s) failing minimumlength=30 -> 204 (or 404), NOT 403!
    let resp_priv_minlen = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=XX&sta=PRIV1&minimumlength=30&nodata=404")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_priv_minlen.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn dataselect_minimumlength_and_longestonly_across_cold_hot_boundary() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;

    // Channel 1 (IU.ANMO.00.BHZ): cold [now-120s, now-60s) (60s) + contiguous hot [now-60s, now-20s) (40s) = 100s contiguous!
    let c1_cold_t = NsTime(sec_align - 120 * 1_000_000_000);
    let c1_hot_t = NsTime(sec_align - 60 * 1_000_000_000);
    let c1_cold =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', c1_cold_t, 1.0, 60, 100);
    let c1_hot =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', c1_hot_t, 1.0, 40, 200);

    // Channel 2 (IU.HRV.00.BHZ): non-contiguous cold [now-200s, now-170s) (30s) and hot [now-90s, now-20s) (70s)
    let c2_cold_t = NsTime(sec_align - 200 * 1_000_000_000);
    let c2_hot_t = NsTime(sec_align - 90 * 1_000_000_000);
    let c2_cold =
        make_v2_records_with_offset("IU", "HRV", "00", "BHZ", 'D', c2_cold_t, 1.0, 30, 300);
    let c2_hot = make_v2_records_with_offset("IU", "HRV", "00", "BHZ", 'D', c2_hot_t, 1.0, 70, 400);

    // Channel 3 (XX.PRIV1.00.BHZ): restricted short cold (5s) + short hot (5s) with gap -> 204 under minimumlength=20
    let p_cold_t = NsTime(sec_align - 200 * 1_000_000_000);
    let p_hot_t = NsTime(sec_align - 50 * 1_000_000_000);
    let p_cold =
        make_v2_records_with_offset("XX", "PRIV1", "00", "BHZ", 'D', p_cold_t, 1.0, 5, 500);
    let p_hot = make_v2_records_with_offset("XX", "PRIV1", "00", "BHZ", 'D', p_hot_t, 1.0, 5, 600);

    let (y, yday, _, _, _, _) = c1_cold_t.to_yday_hms_ns().unwrap();
    let y_s = format!("{y:04}");
    let d_s = format!("{yday:03}");
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        &y_s,
        &d_s,
        &c1_cold,
    );
    write_sds_file(&archive_dir, "IU", "HRV", "00", "BHZ", &y_s, &d_s, &c2_cold);
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV1",
        "00",
        "BHZ",
        &y_s,
        &d_s,
        &p_cold,
    );

    let (seedlink_url, server_handle) = spawn_mock_seedlink_server(vec![
        ("IU_ANMO".to_string(), 1, c1_hot),
        ("IU_HRV".to_string(), 2, c2_hot),
        ("XX_PRIV1".to_string(), 3, p_hot),
    ])
    .await;

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.hot_cache_secs = 0;
    cfg.realtime.io_timeout_secs = 5;
    cfg.auth.restricted_stations = vec!["XX.*".to_string()];

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    let start_iso = NsTime(sec_align - 210 * 1_000_000_000)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap();
    let end_iso = NsTime(sec_align)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap();

    // 1. minimumlength=90: IU.ANMO cold(60s)+hot(40s)=100s passes! IU.HRV (30s and 70s) is dropped!
    let resp_min = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&starttime={start_iso}&endtime={end_iso}&minimumlength=90"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_min.status(), StatusCode::OK);
    let recs_min = parse_all_mseed_records(&read_body_bytes(resp_min.into_body()).await);
    assert_eq!(recs_min.len(), 2);
    assert_eq!(recs_min[0].5[0], 100);
    assert_eq!(recs_min[1].5[0], 200);

    // 2. minimumlength=110 on IU.ANMO -> 204 No Content (neither cold nor hot emitted)
    let resp_none = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime={start_iso}&endtime={end_iso}&minimumlength=110"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_none.status(), StatusCode::NO_CONTENT);

    // 3. longestonly=true on IU.HRV picks the 70s hot segment and drops the 30s cold segment
    let resp_long = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=IU&sta=HRV&starttime={start_iso}&endtime={end_iso}&longestonly=true"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_long.status(), StatusCode::OK);
    let recs_long = parse_all_mseed_records(&read_body_bytes(resp_long.into_body()).await);
    assert_eq!(recs_long.len(), 1);
    assert_eq!(recs_long[0].5[0], 400);

    // 4. Restricted short cold (5s) + short hot (5s) failing minimumlength=20 -> 204, NOT 403
    let resp_priv = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/fdsnws/dataselect/1/query?net=XX&sta=PRIV1&starttime={start_iso}&endtime={end_iso}&minimumlength=20"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_priv.status(), StatusCode::NO_CONTENT);

    server_handle.abort();
}

#[tokio::test]
async fn dataselect_truncated_eof_sourceid_exceeds_v2_and_v3_pub_version_quality() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // 1. Truncated-EOF file: valid v2 record + trailing 24 partial bytes
    let t0 = NsTime::parse_str("2024-05-01T00:00:00Z").unwrap();
    let mut trunc_bytes =
        make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t0, 1.0, 20, 100);
    trunc_bytes.extend_from_within(..24);
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "122",
        &trunc_bytes,
    );

    // 2. miniSEED v3 record with SourceId exceeding v2 limits
    let long_sid = SourceId::new("LONGNET", "LONGSTA", "00", "B", "H", "Z").unwrap();
    let long_v3 = make_v3_record_with_pub_version(long_sid, 2, t0, 1.0, 15, 700, 512);
    write_sds_file(
        &archive_dir,
        "LONGNET",
        "LONGSTA",
        "00",
        "BHZ",
        "2024",
        "122",
        &long_v3,
    );

    // 3. miniSEED v3 pub_version quality mapping (no FDSN.DataQuality JSON): 1=R, 3=Q, 4=M
    let sid_r = SourceId::from_nslc("IU", "HRV", "00", "BHZ").unwrap();
    let sid_q = SourceId::from_nslc("IU", "HRV", "00", "BHN").unwrap();
    let sid_m = SourceId::from_nslc("IU", "HRV", "00", "BHE").unwrap();
    let v3_r = make_v3_record_with_pub_version(sid_r, 1, t0, 1.0, 10, 111, 512);
    let v3_q = make_v3_record_with_pub_version(sid_q, 3, t0, 1.0, 10, 222, 512);
    let v3_m = make_v3_record_with_pub_version(sid_m, 4, t0, 1.0, 10, 333, 512);
    write_sds_file(&archive_dir, "IU", "HRV", "00", "BHZ", "2024", "122", &v3_r);
    write_sds_file(&archive_dir, "IU", "HRV", "00", "BHN", "2024", "122", &v3_q);
    write_sds_file(&archive_dir, "IU", "HRV", "00", "BHE", "2024", "122", &v3_m);

    // 4. Competing qualities for IU.COL.00.BHZ: R (day file) and M (day file) -> quality=B prefers M
    let col_r = make_v2_records_with_offset("IU", "COL", "00", "BHZ", 'R', t0, 1.0, 10, 888);
    let col_m = make_v2_records_with_offset("IU", "COL", "00", "BHZ", 'M', t0, 1.0, 10, 999);
    let mut col_dir = archive_dir.join("2024/IU/COL/BHZ.D");
    fs::create_dir_all(&col_dir).unwrap();
    fs::write(col_dir.join("IU.COL.00.BHZ.R.2024.122"), &col_r).unwrap();
    col_dir = archive_dir.join("2024/IU/COL/BHZ.D");
    fs::write(col_dir.join("IU.COL.00.BHZ.M.2024.122"), &col_m).unwrap();

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.services.allow_miniseed3 = true;

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    // Truncated EOF file serves valid record cleanly
    let resp_trunc = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_trunc.status(), StatusCode::OK);
    let trunc_recs = parse_all_mseed_records(&read_body_bytes(resp_trunc.into_body()).await);
    assert_eq!(trunc_recs.len(), 1);
    assert_eq!(trunc_recs[0].5[0], 100);

    // SourceIdExceedsV2 skipped under format=miniseed (204), served under format=miniseed3 (200)
    let resp_long_v2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=LONGNET&sta=LONGSTA")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_long_v2.status(), StatusCode::NO_CONTENT);

    let resp_long_v3 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=LONGNET&sta=LONGSTA&format=miniseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_long_v3.status(), StatusCode::OK);
    let long_recs = parse_all_mseed_records(&read_body_bytes(resp_long_v3.into_body()).await);
    assert_eq!(long_recs.len(), 1);
    assert_eq!(long_recs[0].0, 3);
    assert_eq!(long_recs[0].5[0], 700);

    // v3 pub_version quality filtering (including lowercase quality=r/q/m)
    for (q_param, expected_q, expected_sample) in
        [("r", 'R', 111), ("Q", 'Q', 222), ("m", 'M', 333)]
    {
        let resp_q = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!(
                        "/fdsnws/dataselect/1/query?net=IU&sta=HRV&quality={q_param}"
                    ))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_q.status(), StatusCode::OK);
        let recs_q = parse_all_mseed_records(&read_body_bytes(resp_q.into_body()).await);
        assert_eq!(recs_q.len(), 1);
        assert_eq!(recs_q[0].4, expected_q);
        assert_eq!(recs_q[0].5[0], expected_sample);
    }

    // quality=b (lowercase B) picks M over R for competing IU.COL.00.BHZ
    let resp_best = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=COL&quality=b")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_best.status(), StatusCode::OK);
    let recs_best = parse_all_mseed_records(&read_body_bytes(resp_best.into_body()).await);
    assert_eq!(recs_best.len(), 1);
    assert_eq!(recs_best[0].4, 'M');
    assert_eq!(recs_best[0].5[0], 999);
}

#[tokio::test]
async fn dataselect_post_queryauth_and_accept_negotiation_and_format_explicit() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");
    let t0 = NsTime::parse_str("2024-07-01T00:00:00Z").unwrap();
    let priv_bytes = make_v2_records_with_offset("XX", "PRIV1", "00", "BHZ", 'D', t0, 1.0, 10, 42);
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV1",
        "00",
        "BHZ",
        "2024",
        "183",
        &priv_bytes,
    );

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.services.allow_miniseed3 = true;
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.restricted_stations = vec!["XX.*".to_string()];
    cfg.auth.users = vec![
        UserPassEntry {
            username: "alice".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "alice",
                "fdsnws",
                "alice-pw",
            ),
            allow_stations: vec!["IU.*".to_string()],
        },
        UserPassEntry {
            username: "bob".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "bob",
                "fdsnws",
                "bob-pw",
            ),
            allow_stations: vec!["XX.PRIV1".to_string()],
        },
    ];

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(state, ListenerContext::default());

    let post_body = "XX PRIV1 00 BHZ 2024-07-01T00:00:00Z 2024-07-01T00:01:00Z\n";
    let uri = "/fdsnws/dataselect/1/queryauth";

    let chal = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chal.status(), StatusCode::UNAUTHORIZED);
    let www = chal
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // Unauthorized alice -> 403
    let alice_hdr = build_digest_auth_header(&www, "alice", "alice-pw", "POST", uri);
    let resp_403 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(AUTHORIZATION, alice_hdr)
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_403.status(), StatusCode::FORBIDDEN);

    // Authorized bob with higher q on mseed2 vs mseed3 -> mseed2
    let bob_hdr = build_digest_auth_header(&www, "bob", "bob-pw", "POST", uri);
    let resp_v2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(AUTHORIZATION, bob_hdr.clone())
                .header(
                    ACCEPT,
                    "application/vnd.fdsn.mseed;q=0.9, application/vnd.fdsn.mseed3;Q=0.5",
                )
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_v2.status(), StatusCode::OK);
    assert_eq!(
        resp_v2.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );

    // Replaying that header with another body is refused, and the client is told to retry with
    // the fresh nonce.
    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(AUTHORIZATION, bob_hdr)
                .body(Body::from("XX * * * 1970-01-01 2100-01-01\n"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);
    let retry = replay.headers().get(WWW_AUTHENTICATE).unwrap();
    assert!(retry.to_str().unwrap().ends_with("stale=true"));

    let bob_hdr = build_digest_auth_header(&www, "bob", "bob-pw", "POST", uri);
    // Higher Q on mseed3 across multiple Accept headers -> mseed3
    let resp_v3 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(AUTHORIZATION, bob_hdr)
                .header(ACCEPT, "application/vnd.fdsn.mseed;q=0.5")
                .header(ACCEPT, "application/vnd.fdsn.mseed3;Q=0.8")
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_v3.status(), StatusCode::OK);
    assert_eq!(
        resp_v3.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed3"
    );

    // Percent-encoded %66ormat=miniseed overrides Accept: application/vnd.fdsn.mseed3
    let get_uri = "/fdsnws/dataselect/1/queryauth?net=XX&sta=PRIV1&%66ormat=miniseed";
    let bob_get_hdr = build_digest_auth_header(&www, "bob", "bob-pw", "GET", get_uri);
    let resp_pct = app
        .oneshot(
            Request::builder()
                .uri(get_uri)
                .header(AUTHORIZATION, bob_get_hdr)
                .header(ACCEPT, "application/vnd.fdsn.mseed3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_pct.status(), StatusCode::OK);
    assert_eq!(
        resp_pct.headers().get(CONTENT_TYPE).unwrap(),
        "application/vnd.fdsn.mseed"
    );
}

#[test]
fn dataselect_hot_window_per_selection_and_seedlink_selector_merging() {
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;

    let now_ns = 1_750_000_000_000_000_000i64;
    let hist_start = 1_580_000_000_000_000_000i64; // ~2020
    let hist_end = hist_start + 3600 * 1_000_000_000;
    let recent_start = now_ns - 120 * 1_000_000_000;
    let recent_end = now_ns - 10 * 1_000_000_000;

    let exact_hist = DataselectSelection {
        channel: Some(ChannelFilter {
            net: Some(vec!["IU".to_string()]),
            sta: Some(vec!["ANMO".to_string()]),
            loc: Some(vec!["00".to_string()]),
            cha: Some(vec!["BHZ".to_string()]),
        }),
        start_ns: Some(hist_start),
        end_ns: Some(hist_end),
        eff_end_ns: Some(hist_end),
    };
    let exact_recent = DataselectSelection {
        channel: Some(ChannelFilter {
            net: Some(vec!["IU".to_string()]),
            sta: Some(vec!["HRV".to_string()]),
            loc: Some(vec!["00".to_string()]),
            cha: Some(vec!["BHZ".to_string()]),
        }),
        start_ns: Some(recent_start),
        end_ns: Some(recent_end),
        eff_end_ns: Some(recent_end),
    };

    let cold_spans = vec![crust_fdsnws::index::SpanRecord {
        span_id: 1,
        section_id: 1,
        network: "IU".to_string(),
        station: "ANMO".to_string(),
        location: "00".to_string(),
        channel: "BHZ".to_string(),
        quality: "D".to_string(),
        sample_rate: 1.0,
        start_ns: hist_start,
        end_ns: hist_end,
        updated_ns: hist_end,
    }];

    // 1. All selections exact and covered -> hot window skipped!
    assert!(
        compute_hot_window(
            &cfg,
            std::slice::from_ref(&exact_hist),
            &cold_spans,
            now_ns,
            None
        )
        .is_none()
    );

    // 2. Historical exact + recent unarchived -> hot window starts at recent_start (NOT hist_start!)
    let plan = compute_hot_window(&cfg, &[exact_hist, exact_recent], &cold_spans, now_ns, None)
        .expect("recent unarchived selection requires hot window");
    assert_eq!(plan.window, (recent_start, recent_end));
    assert_eq!(plan.selections.len(), 1);

    // 3. SeedLink selector merging: All absorbs Specific; "*" preserves concrete station selectors
    let post_body = "\
IU ANMO 00 BHZ 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
* * 00 HHZ 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
IU HRV 00 BHZ 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
IU HRV * * 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
IU COL 00 BHZ 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
IU COL 00 EXT4 2024-01-01T00:00:00Z 2024-01-01T00:01:00Z
";
    let ro = RequestOptions::parse_post(
        ServiceKind::Dataselect,
        post_body.as_bytes(),
        &cfg.limits,
        &["miniseed"],
    )
    .unwrap();
    let sels = build_dataselect_selections(&ro, None).unwrap();
    let configs = build_seedlink_stream_configs(&sels);

    let anmo = configs.iter().find(|c| c.station_id == "IU_ANMO").unwrap();
    assert_eq!(
        anmo.selectors,
        vec!["00BHZ".to_string(), "00HHZ".to_string()]
    );
    let hrv = configs.iter().find(|c| c.station_id == "IU_HRV").unwrap();
    assert!(
        hrv.selectors.is_empty(),
        "All selector on IU_HRV must not be narrowed"
    );
    let col = configs.iter().find(|c| c.station_id == "IU_COL").unwrap();
    assert!(
        col.selectors.is_empty(),
        "extended v3 channel on IU_COL must widen to All selectors"
    );
    let wild = configs.iter().find(|c| c.station_id == "*").unwrap();
    assert_eq!(wild.selectors, vec!["00HHZ".to_string()]);
}

#[tokio::test]
async fn dataselect_v3_to_v2_and_hot_tail_413_before_200_ok() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Single compact v3 record (well under 4096 bytes) repacks to 4096 bytes in v2 -> exceeds 2048 limit!
    let t0 = NsTime::parse_str("2024-08-01T00:00:00Z").unwrap();
    let sid = SourceId::from_nslc("IU", "HRV", "00", "BHZ").unwrap();
    let compact_v3 = make_v3_record_with_pub_version(sid, 2, t0, 1.0, 20, 100, 256);
    assert!(compact_v3.len() < 1024);
    write_sds_file(
        &archive_dir,
        "IU",
        "HRV",
        "00",
        "BHZ",
        "2024",
        "214",
        &compact_v3,
    );

    // Hot tail with > chunk_size bytes (e.g. 4 x 512 = 2048 bytes, chunk_size = 512, max_bytes = 1500)
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.hot_cache_secs = 120;
    cfg.limits.dataselect_max_bytes = 1500;
    cfg.limits.dataselect_stream_chunk_bytes = 512;

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let cache = Arc::new(HotWaveformCache::new(120));
    for i in 0..4 {
        let pkt = make_v2_records_with_offset(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'D',
            NsTime(sec_align - (60 - i * 10) * 1_000_000_000),
            1.0,
            10,
            i as i32 * 10,
        );
        cache.insert_record(&pkt);
    }
    state.set_hot_cache(Some(cache));

    let app = build_router(state, ListenerContext::default());

    // 1. v3 -> v2 expansion returns 413 cleanly
    let resp_v3 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=HRV")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_v3.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 2. Hot-tail exceeding max_bytes across multiple chunks returns 413 BEFORE committing 200 OK
    let resp_hot = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_hot.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn dataselect_client_disconnect_releases_semaphore_permit() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");

    // Write ~512 KiB archive data so streaming spans multiple 512-byte chunks
    let t0 = NsTime::parse_str("2024-09-01T00:00:00Z").unwrap();
    let mut big_bytes = Vec::new();
    for step in 0..1024 {
        let t = NsTime(t0.as_nanos() + step * 10 * 1_000_000_000);
        big_bytes.extend_from_slice(&make_v2_records_with_offset(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'D',
            t,
            1.0,
            10,
            step as i32,
        ));
    }
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "245",
        &big_bytes,
    );

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = false;
    cfg.limits.max_concurrent_dataselect = 1;
    cfg.limits.dataselect_stream_chunk_bytes = 512;

    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let srv_state = Arc::clone(&state);
    let srv_handle = tokio::spawn(async move {
        let _ = serve_http(listener, srv_state, shutdown_rx).await;
    });

    // Connect, read headers + first chunk, then abruptly drop the client TCP stream
    {
        let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        tcp.write_all(
            b"GET /fdsnws/dataselect/1/query?net=IU&sta=ANMO HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await
        .unwrap();
        let mut head = [0u8; 512];
        let n = tcp.read(&mut head).await.unwrap();
        assert!(String::from_utf8_lossy(&head[..n]).starts_with("HTTP/1.1 200 OK\r\n"));
        // Drop tcp here mid-stream
    }

    // Permit must be released promptly upon client disconnect
    let released = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state.snapshot().dataselect_semaphore.available_permits() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        released.is_ok(),
        "dataselect semaphore permit must be released on client disconnect"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), srv_handle).await;
}

#[tokio::test]
async fn dataselect_spawn_hot_cache_consumer_and_live_reload() {
    let dir = TempDir::new().unwrap();
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let pkt = make_v2_records_with_offset(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        NsTime(sec_align - 10 * 1_000_000_000),
        1.0,
        10,
        777,
    );
    let (seedlink_url, server_handle) =
        spawn_mock_seedlink_server(vec![("IU_ANMO".to_string(), 1, pkt)]).await;

    let mut cfg0 = FdsnwsConfig::default();
    cfg0.realtime.enabled = true;
    cfg0.realtime.source = "slink".to_string();
    cfg0.realtime.seedlink_url = seedlink_url.clone();
    cfg0.realtime.hot_cache_secs = 0;
    cfg0.realtime.io_timeout_secs = 5;

    let (state, _) = setup_indexed_state(&dir, cfg0.clone()).await;
    let hot_cache = Arc::new(HotWaveformCache::new(0));
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let consumer_handle = spawn_hot_cache_consumer(
        "crust-fdsnws".to_string(),
        Some(dir.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&hot_cache),
        reload_rx,
        shutdown_rx,
    );

    assert!(state.snapshot().hot_cache.is_none());

    // Live reload 0 -> 60: attaches hot_cache and streams packet from mock SeedLink server
    let mut cfg60 = cfg0.clone();
    cfg60.realtime.hot_cache_secs = 60;
    state.update_config(cfg60.clone()).unwrap();
    let _ = reload_tx.send(1);

    let populated = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if state.snapshot().hot_cache.is_some() && hot_cache.len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        populated.is_ok(),
        "hot_cache must populate after live reload from 0 -> 60"
    );

    let app = build_router(Arc::clone(&state), ListenerContext::default());
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let recs = parse_all_mseed_records(&read_body_bytes(resp.into_body()).await);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].5[0], 777);

    // Live reload 60 -> 0: clears and detaches hot_cache
    state.update_config(cfg0).unwrap();
    let _ = reload_tx.send(2);
    assert!(state.snapshot().hot_cache.is_none());
    assert!(hot_cache.is_empty());

    // Live reload 0 -> 60 again: re-attaches and repopulates hot_cache
    state.update_config(cfg60).unwrap();
    let _ = reload_tx.send(3);
    let repopulated = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if state.snapshot().hot_cache.is_some() && hot_cache.len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        repopulated.is_ok(),
        "hot_cache must repopulate after live reload back to 60"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), consumer_handle).await;
    server_handle.abort();
}

fn wildcard_selection(start_ns: i64, end_ns: i64) -> DataselectSelection {
    DataselectSelection {
        channel: None,
        start_ns: Some(start_ns),
        end_ns: Some(end_ns),
        eff_end_ns: Some(end_ns),
    }
}

#[test]
fn wildcard_hot_window_starts_no_earlier_than_lookback() {
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    let now_ns = 1_750_000_000_000_000_000i64;
    let hour = 3600 * 1_000_000_000i64;
    let day_ago = now_ns - 24 * hour;

    // Yesterday through now: only the last hour may come from the hot tail.
    let plan = compute_hot_window(
        &cfg,
        &[wildcard_selection(day_ago, now_ns)],
        &[],
        now_ns,
        None,
    )
    .expect("wildcard reaching now needs hot data");
    assert_eq!(plan.window, (now_ns - hour, now_ns));

    // Entirely older than the lookback: no hot window at all.
    assert!(
        compute_hot_window(
            &cfg,
            &[wildcard_selection(day_ago, day_ago + hour)],
            &[],
            now_ns,
            None
        )
        .is_none()
    );
}

/// SeedLink stand-in that accepts connections and never answers.
async fn spawn_stalled_seedlink_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("slink://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    (url, handle)
}

fn hot_dataselect_uri(start: NsTime, end: NsTime) -> String {
    let fmt = |t: NsTime| {
        t.format(TimeFormat::IsoMonthDayZ, Subseconds::None)
            .unwrap()
    };
    format!(
        "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&starttime={}&endtime={}",
        fmt(start),
        fmt(end)
    )
}

#[tokio::test]
async fn hot_collection_stops_at_dataselect_max_bytes() {
    let dir = TempDir::new().unwrap();
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let mut pkts = Vec::new();
    for i in 0..10u64 {
        let t = NsTime(sec_align - (100 - 5 * i as i64) * 1_000_000_000);
        pkts.push((
            "IU_ANMO".to_string(),
            i + 1,
            make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t, 1.0, 5, 10),
        ));
    }
    let (seedlink_url, _server) = spawn_mock_seedlink_server(pkts).await;

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.io_timeout_secs = 5;
    cfg.limits.dataselect_max_bytes = 1100; // two 512-byte records fit, ten do not
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let snap = state.snapshot();

    let sel = wildcard_selection(sec_align - 200_000_000_000, sec_align);
    let result = crust_fdsnws::dataselect::hot::fetch_seedlink_time_tail(
        &snap,
        None,
        &[sel],
        &["*".to_string()],
        sec_align - 200_000_000_000,
        sec_align,
    )
    .await;
    assert_eq!(
        result.incomplete,
        Some(crust_fdsnws::dataselect::hot::HotTailError::TooLarge)
    );
    assert!(
        result.records.len() <= 2,
        "collected {}",
        result.records.len()
    );
}

#[tokio::test]
async fn hot_tail_rejected_station_is_never_a_complete_result() {
    assert_rejected_station_is_unavailable(false).await;
}

#[tokio::test]
async fn hot_tail_station_rejected_on_reconnect_is_never_a_complete_result() {
    assert_rejected_station_is_unavailable(true).await;
}

async fn assert_rejected_station_is_unavailable(drop_first: bool) {
    let dir = TempDir::new().unwrap();
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let pkt = make_v2_records_with_offset(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        NsTime(sec_align - 10 * 1_000_000_000),
        1.0,
        10,
        777,
    );
    let (seedlink_url, _server) = spawn_mock_seedlink_server_rejecting(
        vec![("IU_ANMO".to_string(), 1, pkt)],
        vec!["IU_BAD".to_string()],
        drop_first,
    )
    .await;

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.io_timeout_secs = 5;
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let snap = state.snapshot();

    let channel = |sta: &str| ChannelFilter {
        net: Some(vec!["IU".to_string()]),
        sta: Some(vec![sta.to_string()]),
        loc: Some(vec!["00".to_string()]),
        cha: Some(vec!["BHZ".to_string()]),
    };
    let selections = [
        DataselectSelection {
            channel: Some(channel("ANMO")),
            start_ns: Some(sec_align - 200_000_000_000),
            end_ns: Some(sec_align),
            eff_end_ns: Some(sec_align),
        },
        DataselectSelection {
            channel: Some(channel("BAD")),
            start_ns: Some(sec_align - 200_000_000_000),
            end_ns: Some(sec_align),
            eff_end_ns: Some(sec_align),
        },
    ];
    let result = crust_fdsnws::dataselect::hot::fetch_seedlink_time_tail(
        &snap,
        None,
        &selections,
        &["*".to_string()],
        sec_align - 200_000_000_000,
        sec_align,
    )
    .await;
    assert_eq!(
        result.incomplete,
        Some(crust_fdsnws::dataselect::hot::HotTailError::Unavailable),
        "a rejected station must not yield a complete hot tail"
    );
}

#[tokio::test]
async fn hot_tail_timeout_returns_503_retry_after_before_headers() {
    let dir = TempDir::new().unwrap();
    let (seedlink_url, _server) = spawn_stalled_seedlink_server().await;
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.io_timeout_secs = 1;
    cfg.limits.retry_after_secs = 9;
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let resp = app
        .oneshot(
            Request::builder()
                .uri(hot_dataselect_uri(
                    NsTime(sec_align - 60_000_000_000),
                    NsTime(sec_align),
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.headers().get("retry-after").unwrap(), "9");
    assert!(resp.headers().get(CONTENT_DISPOSITION).is_none());
}

/// A SeedLink error (here a TLS setup failure after the TCP probe passed) must not degrade to a
/// 200 with cold data only.
#[tokio::test]
async fn hot_tail_stream_error_returns_503_retry_after_not_cold_only_200() {
    let dir = TempDir::new().unwrap();
    let (seedlink_url, _server) = spawn_stalled_seedlink_server().await;
    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url.replace("slink://", "slinks://");
    cfg.realtime.tls_ca_file = dir.path().join("missing-ca.pem").display().to_string();
    cfg.realtime.io_timeout_secs = 5;
    cfg.limits.retry_after_secs = 9;
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let resp = app
        .oneshot(
            Request::builder()
                .uri(hot_dataselect_uri(
                    NsTime(sec_align - 60_000_000_000),
                    NsTime(sec_align),
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.headers().get("retry-after").unwrap(), "9");
}

/// Cold archive and an identical hot copy: the pre-send estimate counts the hot copy as 0 (it is
/// deduplicated), so the stream must agree and not abort for counting it again.
#[tokio::test]
async fn cold_plus_overlapping_hot_under_limit_streams_fully_over_limit_rejected_before_200() {
    let dir = TempDir::new().unwrap();
    let archive_dir = dir.path().join("archive");
    let now = current_utc_nstime();
    let sec_align = (now.as_nanos() / 1_000_000_000) * 1_000_000_000;
    let t0 = NsTime(sec_align - 120 * 1_000_000_000);
    let t1 = NsTime(sec_align - 100 * 1_000_000_000);
    let r0 = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t0, 1.0, 5, 10);
    let r1 = make_v2_records_with_offset("IU", "ANMO", "00", "BHZ", 'D', t1, 1.0, 5, 20);
    let cold: Vec<u8> = [r0.clone(), r1.clone()].concat();
    let (y, yday, _, _, _, _) = t0.to_yday_hms_ns().unwrap();
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        &format!("{y:04}"),
        &format!("{yday:03}"),
        &cold,
    );
    let (seedlink_url, _server) = spawn_mock_seedlink_server(vec![
        ("IU_ANMO".to_string(), 1, r0),
        ("IU_ANMO".to_string(), 2, r1),
    ])
    .await;

    let mut cfg = FdsnwsConfig::default();
    cfg.realtime.enabled = true;
    cfg.realtime.seedlink_url = seedlink_url;
    cfg.realtime.io_timeout_secs = 5;
    cfg.limits.dataselect_stream_chunk_bytes = 512;
    let (state, _) = setup_indexed_state(&dir, cfg).await;
    let base_cfg = state.snapshot().config.clone();
    let app = build_router(Arc::clone(&state), ListenerContext::default());
    let uri = hot_dataselect_uri(
        NsTime(t0.as_nanos() - 5_000_000_000),
        NsTime(sec_align + 5_000_000_000),
    );

    let mut under = base_cfg.clone();
    under.limits.dataselect_max_bytes = 1100;
    state.update_config(under).unwrap();
    let resp = app
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_body_bytes(resp.into_body()).await;
    assert_eq!(parse_all_mseed_records(&body).len(), 2);

    let mut over = base_cfg;
    over.limits.dataselect_max_bytes = 900;
    state.update_config(over).unwrap();
    let resp = app
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
