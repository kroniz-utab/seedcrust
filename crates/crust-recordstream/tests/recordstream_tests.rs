use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crust_ipc::{ShmRingWriter, TOPIC_WAVEFORM};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3};
use crust_recordstream::{
    MseedFormatVersion, ProtocolPreference, RecordStream, RecordStreamConfig, RecordStreamError,
    SeedLinkEndpoint, StateEntry, StateFile, StateFileFormat, StreamEndpoint, StreamOrigin,
    TlsClientOptions, WaveformEnvelope, parse_stream_uri,
};
use crust_slink_proto::{
    AuthCredentials, HelloResponse, InfoLevel, ProtocolVersion, ServerAction, ServerSession,
    StreamConfig, V3Frame, V4Frame, chunk_v3_info_xml, v3_wire_seq,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

fn build_ms2(net: &str, sta: &str, seq_tag: i32) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(
        &opts,
        SampleSlice::I32(&[seq_tag, seq_tag + 1, seq_tag + 2]),
    )
    .unwrap()
    .0
    .pop()
    .unwrap()
}

fn build_ms3(sid_str: &str, seq_tag: i32) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[seq_tag, seq_tag + 1]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

#[test]
fn waveform_envelope_and_uri_and_statefile_roundtrips() {
    // URI parsing
    assert!(matches!(
        parse_stream_uri("shm:///tmp/wave.shm").unwrap(),
        StreamEndpoint::Shm { .. }
    ));
    assert!(matches!(
        parse_stream_uri("slink://example.org").unwrap(),
        StreamEndpoint::SeedLink(SeedLinkEndpoint {
            port: 18000,
            tls: false,
            ..
        })
    ));
    assert!(matches!(
        parse_stream_uri("slinks://[::1]:18500").unwrap(),
        StreamEndpoint::SeedLink(SeedLinkEndpoint {
            port: 18500,
            tls: true,
            ..
        })
    ));

    // WaveformEnvelope binary roundtrip & IPC frame check
    let ms3 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 42);
    let env = WaveformEnvelope::from_mseed_record(987_654_321, ms3.clone()).unwrap();
    assert_eq!(env.format_version, MseedFormatVersion::V3);
    let frame = env.to_ipc_frame().unwrap();
    assert_eq!(frame.topic_id, TOPIC_WAVEFORM);
    let decoded = WaveformEnvelope::from_ipc_frame(&frame).unwrap();
    assert_eq!(decoded, env);

    // StateFile #V2 and legacy roundtrip + atomic save (no leftover .tmp)
    let dir = TempDir::new().unwrap();
    let sf_path = dir.path().join("crust.state");
    let sf = StateFile::new(vec![
        StateEntry {
            station_id: "XX_TEST".into(),
            sequence: Some((1u64 << 63) + 99),
            timestamp: Some("2024-08-03T17:23:18.123456789Z".into()),
        },
        StateEntry {
            station_id: "XX_*".into(),
            sequence: Some(55),
            timestamp: None,
        },
    ]);
    sf.write_atomic(&sf_path, StateFileFormat::V2).unwrap();
    assert!(!dir.path().join("crust.state.tmp").exists());
    let (loaded, warnings) = StateFile::load(&sf_path).unwrap().unwrap();
    assert!(warnings.is_empty());
    assert_eq!(loaded.entries[0].sequence, Some((1u64 << 63) + 99));
    // Wildcard entry in multi-station mode written as UNSET
    assert_eq!(loaded.entries[1].sequence, None);

    // Legacy statefile parse
    let legacy_raw =
        "XX      TEST    1234567890 2021,11,19,17,23,18\nXX      UNI     555\nXX      NONE    -1\n";
    let (leg, leg_warn) = StateFile::parse(legacy_raw);
    assert!(leg_warn.is_empty());
    assert_eq!(leg.entries[0].station_id, "XX_TEST");
    assert_eq!(leg.entries[0].sequence, Some(1_234_567_890));
    assert_eq!(
        leg.entries[0].timestamp.as_deref(),
        Some("2021-11-19T17:23:18Z")
    );
    assert_eq!(leg.entries[1].station_id, "*");
    assert_eq!(leg.entries[1].sequence, Some(555));
    assert_eq!(leg.entries[2].sequence, None);
}

async fn spawn_mock_seedlink_server(
    stored: Vec<(u64, String, Vec<u8>)>,
    require_auth: Option<&'static str>,
    v3_only: bool,
    tls_acceptor: Option<TlsAcceptor>,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    spawn_mock_seedlink_server_with_epoch(stored, require_auth, v3_only, tls_acceptor, None, 0)
        .await
}

async fn spawn_mock_seedlink_server_with_epoch(
    stored: Vec<(u64, String, Vec<u8>)>,
    require_auth: Option<&'static str>,
    v3_only: bool,
    tls_acceptor: Option<TlsAcceptor>,
    ring_epoch: Option<&'static str>,
    // The first N connections are dropped right after accept (an unreachable server).
    fail_first_conns: usize,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_bg = Arc::clone(&conn_count);

    let handle = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let idx = conn_count_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let stored = stored.clone();
            let tls_acc = tls_acceptor.clone();
            if idx <= fail_first_conns {
                continue;
            }
            tokio::spawn(async move {
                enum Io {
                    Plain(tokio::net::TcpStream),
                    Tls(Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>),
                }
                impl Io {
                    async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                        match self {
                            Self::Plain(s) => s.read(buf).await,
                            Self::Tls(s) => s.read(buf).await,
                        }
                    }
                    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
                        match self {
                            Self::Plain(s) => s.write_all(buf).await,
                            Self::Tls(s) => s.write_all(buf).await,
                        }
                    }
                }

                let mut io = if let Some(acc) = tls_acc {
                    match acc.accept(tcp).await {
                        Ok(tls) => Io::Tls(Box::new(tls)),
                        Err(_) => return,
                    }
                } else {
                    Io::Plain(tcp)
                };

                let mut session =
                    ServerSession::new(require_auth.is_some()).with_single_station("XX_TEST");
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        let actions = session.handle_command(&line);
                        for act in actions {
                            match act {
                                ServerAction::SendHello => {
                                    let caps = if v3_only {
                                        vec!["SLPROTO:3.1".into(), "CAP".into()]
                                    } else {
                                        vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                            "AUTH:USERPASS".into(),
                                        ]
                                    };
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test DC".into(),
                                        capabilities: caps,
                                    };
                                    if io.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    let wire = match session.protocol {
                                        ProtocolVersion::V3_1 => rep.to_wire_v3(),
                                        ProtocolVersion::V4_0 => rep.to_wire_v4(),
                                    };
                                    if io.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::VerifyAuth(creds) => {
                                    let ok = match require_auth {
                                        Some(expected) => {
                                            creds.to_wire_arg().ok().as_deref() == Some(expected)
                                        }
                                        None => true,
                                    };
                                    let rep = session.set_authenticated(ok);
                                    if io.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { level, .. } => match session.protocol {
                                    ProtocolVersion::V3_1 => {
                                        let xml = format!("<seedlink level=\"{level}\"/>");
                                        for frame in chunk_v3_info_xml(xml.as_bytes()).unwrap() {
                                            let _ = io.write_all(&frame.encode().unwrap()).await;
                                        }
                                    }
                                    ProtocolVersion::V4_0 => {
                                        let epoch_field = ring_epoch
                                            .map(|e| format!(",\"ring_epoch\":\"{e}\""))
                                            .unwrap_or_default();
                                        let json = format!(
                                            "{{\"software\":\"mock/1.0\",\"organization\":\"Test\",\"item\":\"{level}\"{epoch_field}}}"
                                        );
                                        let frame = V4Frame::json_info(1, json.into_bytes());
                                        let _ = io.write_all(&frame.encode().unwrap()).await;
                                    }
                                },
                                ServerAction::SendCat => {
                                    let _ = io.write_all(b"XX TEST Test Station\r\nEND").await;
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    for (seq, sta, raw) in &stored {
                                        let include =
                                            if min_seq == crust_slink_proto::SL_ALL_DATA_SEQUENCE {
                                                true
                                            } else {
                                                *seq >= min_seq
                                            };
                                        if !include {
                                            continue;
                                        }
                                        // Simulate drop after 1st packet on conn #1 if not fetch_only & multiple packets exist
                                        let bytes = match session.protocol {
                                            ProtocolVersion::V3_1 => V3Frame::Data {
                                                seq: v3_wire_seq(*seq),
                                                payload: raw.clone(),
                                            }
                                            .encode()
                                            .unwrap(),
                                            ProtocolVersion::V4_0 => {
                                                V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap()
                                            }
                                        };
                                        if io.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                        let _ = idx;
                                    }
                                    if fetch_only {
                                        let _ = io.write_all(b"END").await;
                                    }
                                }
                                ServerAction::Close => return,
                            }
                        }
                    }

                    match io.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    (port, conn_count, handle)
}

#[tokio::test]
async fn shm_streaming_and_overrun_gap_backfill_recovery() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("waveforms.shm");

    // 4-slot SHM ringbuffer so writing 10 records causes OverrunGap on slow reader
    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();

    let mut all_records = Vec::new();
    for seq in 1..=10u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Backfill SeedLink v4 server holds all 10 records
    let (port, _conns, srv_handle) =
        spawn_mock_seedlink_server(all_records.clone(), None, false, None).await;

    // Write records 1..=2 and read them over shm://
    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let endpoint = StreamEndpoint::Shm {
        path: shm_path.clone(),
        backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
    };
    let cfg = RecordStreamConfig::new(
        endpoint,
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(rs.active_origin(), StreamOrigin::Shm);

    let r1 = rs.next_record().await.unwrap().unwrap();
    let r2 = rs.next_record().await.unwrap().unwrap();
    assert_eq!((r1.origin, r1.envelope.sequence), (StreamOrigin::Shm, 1));
    assert_eq!((r2.origin, r2.envelope.sequence), (StreamOrigin::Shm, 2));

    // Overrun the 4-slot ring by writing sequences 3..=10 (slots hold only 7..=10)
    for (seq, _, raw) in &all_records[2..10] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    // Reader detects OverrunGap, automatically runs SeedLink ENDFETCH backfill from seq 3,
    // yields 3..=10 with zero gaps, and tracks backfill_events() == 1!
    let mut seqs = vec![1, 2];
    for _ in 3..=10 {
        let rec = rs.next_record().await.unwrap().unwrap();
        seqs.push(rec.envelope.sequence);
    }
    assert_eq!(seqs, (1..=10).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(rs.last_sequence(), Some(10));

    srv_handle.abort();
}

#[tokio::test]
async fn slink_v3_v4_info_and_auto_remote_fallback() {
    // 1. SeedLink v3.1 server & auto fallback when shm:// does not exist
    let ms2_recs: Vec<(u64, String, Vec<u8>)> = (1..=3u64)
        .map(|s| (s, "XX_TEST".into(), build_ms2("XX", "TEST", s as i32)))
        .collect();
    let (v3_port, _, v3_srv) = spawn_mock_seedlink_server(ms2_recs, None, true, None).await;

    let missing_shm = TempDir::new().unwrap().path().join("nonexistent.shm");
    let auto_ep = StreamEndpoint::Auto {
        shm_path: missing_shm,
        remote: SeedLinkEndpoint::plaintext("127.0.0.1", v3_port),
    };
    let mut cfg = RecordStreamConfig::new(
        auto_ep,
        vec![StreamConfig {
            station_id: "*".into(),
            selectors: vec!["BHZ".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.dialup = true;

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(rs.active_origin(), StreamOrigin::SeedLink);

    let mut got = Vec::new();
    while let Some(rec) = rs.next_record().await.unwrap() {
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, vec![1, 2, 3]);

    // 2. Inline INFO request on v4 server
    let ms3_recs = vec![(
        42u64,
        "XX_TEST".into(),
        build_ms3("FDSN:XX_TEST_00_B_H_Z", 42),
    )];
    let (v4_port, _, v4_srv) = spawn_mock_seedlink_server(ms3_recs, None, false, None).await;
    let mut rs4 = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", v4_port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();
    let info_bytes = rs4.request_info(InfoLevel::Id).await.unwrap();
    let info_str = String::from_utf8(info_bytes).unwrap();
    assert!(info_str.contains("\"software\":\"mock/1.0\""));
    let p4 = rs4.next_record().await.unwrap().unwrap();
    assert_eq!(p4.envelope.sequence, 42);

    v3_srv.abort();
    v4_srv.abort();
}

#[tokio::test]
async fn slinks_tls_auth_ca_dir_and_untrusted_rejection() {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();

    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls_pemfile::certs(&mut cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .unwrap()
        .unwrap();
    let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

    let ms3_recs = vec![(
        100u64,
        "XX_TEST".into(),
        build_ms3("FDSN:XX_TEST_00_B_H_Z", 100),
    )];
    let test_cred = format!("{}-fixture-input", "alice");
    let expected_auth: &'static str =
        Box::leak(format!("USERPASS alice {test_cred}").into_boxed_str());
    let (tls_port, _, tls_srv) =
        spawn_mock_seedlink_server(ms3_recs, Some(expected_auth), false, Some(acceptor)).await;

    // 1. Trusted CA dir with an unparsable garbage file + valid AUTH USERPASS succeeds
    let ca_dir = TempDir::new().unwrap();
    std::fs::write(ca_dir.path().join("ca.pem"), cert_pem.as_bytes()).unwrap();
    std::fs::write(ca_dir.path().join("aaa-not-a-cert.crt"), b"garbage\n").unwrap();

    let mut ep = SeedLinkEndpoint::tls("localhost", tls_port);
    ep.protocol = ProtocolPreference::PinV4;
    ep.auth = Some(AuthCredentials::UserPass {
        username: "alice".into(),
        password: test_cred.clone(),
    });
    ep.tls_options = TlsClientOptions {
        ca_cert_dir: Some(ca_dir.path().to_path_buf()),
        use_native_roots: false,
        use_libslink_env: false,
        handshake_timeout: Duration::from_secs(5),
        ..TlsClientOptions::default()
    };

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep.clone()),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.dialup = true;
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let rec = rs.next_record().await.unwrap().unwrap();
    assert_eq!(rec.envelope.sequence, 100);
    assert!(rs.next_record().await.unwrap().is_none());

    // 2. Wrong AUTH fails fast with AuthFailed
    let mut bad_auth_ep = ep.clone();
    bad_auth_ep.auth = Some(AuthCredentials::UserPass {
        username: "alice".into(),
        password: "wrong".into(),
    });
    let err = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::SeedLink(bad_auth_ep),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .err()
    .unwrap();
    assert!(
        matches!(err, RecordStreamError::AuthFailed(_)),
        "got {err:?}"
    );

    // 3. Untrusted CA rejects server certificate
    let rogue = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let mut untrusted_ep = ep.clone();
    untrusted_ep.tls_options.ca_cert_dir = None;
    untrusted_ep.tls_options.ca_pem = Some(rogue.cert.pem().into_bytes());
    let tls_err = tokio::time::timeout(
        Duration::from_secs(2),
        RecordStream::connect(RecordStreamConfig::new(
            StreamEndpoint::SeedLink(untrusted_ep),
            vec![],
        )),
    )
    .await;
    // Either immediate TLS error or timeout while backoff-retrying untrusted cert
    if let Ok(Ok(_)) = tls_err {
        panic!("untrusted certificate must not connect");
    }

    // 4. Silent peer TLS handshake times out within handshake_timeout
    let silent_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent_listener.local_addr().unwrap().port();
    let _silent_task = tokio::spawn(async move {
        if let Ok((sock, _)) = silent_listener.accept().await {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(sock);
        }
    });
    let mut silent_ep = ep;
    silent_ep.port = silent_port;
    silent_ep.tls_options.handshake_timeout = Duration::from_millis(100);
    let mut silent_cfg = RecordStreamConfig::new(StreamEndpoint::SeedLink(silent_ep), vec![]);
    silent_cfg.backoff.initial = Duration::from_millis(20);
    let silent_res = tokio::time::timeout(
        Duration::from_millis(500),
        RecordStream::connect(silent_cfg),
    )
    .await;
    assert!(
        silent_res.is_err(),
        "silent peer must remain bounded by handshake timeout"
    );

    tls_srv.abort();
}

#[tokio::test]
async fn slink_auth_jwt_and_exponential_backoff_reconnect_resumes_sequence() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::spawn(async move {
                let mut session = ServerSession::new(true);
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
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into(), "AUTH:JWT".into()],
                                    };
                                    let _ = tcp.write_all(hello.to_wire().as_bytes()).await;
                                }
                                ServerAction::SendReply(rep) => {
                                    let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                }
                                ServerAction::VerifyAuth(creds) => {
                                    let ok = matches!(
                                        creds,
                                        AuthCredentials::Jwt(ref t) if t == "tok-123"
                                    );
                                    let rep = session.set_authenticated(ok);
                                    let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 1 {
                                        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", 10);
                                        let pkt = V4Frame::mseed_data(3, 10, "XX_TEST", raw)
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        let _ = tcp.write_all(&pkt).await;
                                        return;
                                    }
                                    let req_seq = session.slots[0].start_seq.unwrap_or(0);
                                    assert_eq!(req_seq, 11, "must resume at last_seq + 1");
                                    let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", 11);
                                    let pkt = V4Frame::mseed_data(3, 11, "XX_TEST", raw)
                                        .unwrap()
                                        .encode()
                                        .unwrap();
                                    let _ = tcp.write_all(&pkt).await;
                                    let _ = tcp.write_all(b"END").await;
                                    return;
                                }
                                ServerAction::SendInfo { .. }
                                | ServerAction::SendCat
                                | ServerAction::Close => return,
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

    let mut ep = SeedLinkEndpoint::plaintext("127.0.0.1", port);
    ep.auth = Some(AuthCredentials::Jwt("tok-123".into()));
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.backoff.initial = Duration::from_millis(20);
    cfg.backoff.max = Duration::from_millis(80);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let r1 = rs.next_record().await.unwrap().unwrap();
    assert_eq!(r1.envelope.sequence, 10);
    let r2 = rs.next_record().await.unwrap().unwrap();
    assert_eq!(r2.envelope.sequence, 11);
    assert!(rs.next_record().await.unwrap().is_none());
    assert_eq!(conns.load(Ordering::SeqCst), 2);

    srv.abort();
}

#[tokio::test]
async fn shm_overrun_gap_deduplicates_shm_and_preserves_monotonic_progress() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("waveforms_dedup.shm");

    // 4-slot SHM ringbuffer so writing 3..=10 leaves tail at seq 7
    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();

    let mut all_records = Vec::new();
    for seq in 1..=11u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Backfill server holds 1..=10
    let (port, _conns, srv_handle) =
        spawn_mock_seedlink_server(all_records[0..10].to_vec(), None, false, None).await;

    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let endpoint = StreamEndpoint::Shm {
        path: shm_path.clone(),
        backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
    };
    let cfg = RecordStreamConfig::new(
        endpoint,
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut seen_seqs = Vec::new();
    let mut progress_seqs = Vec::new();

    for _ in 1..=2 {
        let rec = rs.next_record().await.unwrap().unwrap();
        seen_seqs.push(rec.envelope.sequence);
        progress_seqs.push(rs.stream_progress()[0].last_seq);
    }

    // Overrun the 4-slot ring with 3..=10 (SHM ring now contains 7..=10)
    for (seq, _, raw) in &all_records[2..10] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    for _ in 3..=10 {
        let rec = rs.next_record().await.unwrap().unwrap();
        seen_seqs.push(rec.envelope.sequence);
        progress_seqs.push(rs.stream_progress()[0].last_seq);
    }
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(rs.stream_progress()[0].last_seq, 10);

    // Write seq 11 into SHM; SHM cursor is still at tail (seq 7), so 7..=10 must be skipped
    // without duplicates and without regressing stream_progress().
    let (seq11, _, raw11) = &all_records[10];
    let env11 = WaveformEnvelope::from_mseed_record(*seq11, raw11.clone()).unwrap();
    writer.write_frame(&env11.to_ipc_frame().unwrap()).unwrap();

    let rec11 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 11 must arrive")
        .unwrap()
        .unwrap();
    assert_eq!(rec11.origin, StreamOrigin::Shm);
    assert_eq!(rec11.envelope.sequence, 11);
    seen_seqs.push(rec11.envelope.sequence);
    progress_seqs.push(rs.stream_progress()[0].last_seq);

    assert_eq!(seen_seqs, (1..=11).collect::<Vec<u64>>());
    assert!(
        progress_seqs.windows(2).all(|w| w[0] <= w[1]),
        "stream_progress() must never regress: {progress_seqs:?}"
    );
    assert_eq!(rs.stream_progress()[0].last_seq, 11);
    assert_eq!(rs.last_sequence(), Some(11));

    srv_handle.abort();
}

#[tokio::test]
async fn seedlink_keepalive_keeps_quiet_stream_alive_and_idle_timeout_disconnects() {
    // 1. Quiet server with keepalive_interval < io_timeout stays connected past io_timeout.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let info_probes = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let probes_bg = Arc::clone(&info_probes);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            conns_bg.fetch_add(1, Ordering::SeqCst);
            let probes = Arc::clone(&probes_bg);
            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let mut delayed_sent = false;
                let mut delay_deadline: Option<tokio::time::Instant> = None;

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
                                        software: "SeedLink v4.0 (quiet mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
                                    };
                                    let _ = tcp.write_all(hello.to_wire().as_bytes()).await;
                                }
                                ServerAction::SendReply(rep) => {
                                    let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                }
                                ServerAction::SendInfo { level, .. } => {
                                    probes.fetch_add(1, Ordering::SeqCst);
                                    let json =
                                        format!("{{\"software\":\"quiet\",\"item\":\"{level}\"}}");
                                    let frame = V4Frame::json_info(1, json.into_bytes());
                                    let _ = tcp.write_all(&frame.encode().unwrap()).await;
                                }
                                ServerAction::StartTransfer { .. } => {
                                    let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);
                                    let pkt = V4Frame::mseed_data(3, 1, "XX_TEST", raw)
                                        .unwrap()
                                        .encode()
                                        .unwrap();
                                    let _ = tcp.write_all(&pkt).await;
                                    delay_deadline = Some(
                                        tokio::time::Instant::now() + Duration::from_millis(240),
                                    );
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
                            }
                        }
                    }

                    tokio::select! {
                        _ = async {
                            if let Some(dl) = delay_deadline {
                                tokio::time::sleep_until(dl).await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if !delayed_sent && delay_deadline.is_some() => {
                            delayed_sent = true;
                            let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", 2);
                            let pkt = V4Frame::mseed_data(3, 2, "XX_TEST", raw)
                                .unwrap()
                                .encode()
                                .unwrap();
                            if tcp.write_all(&pkt).await.is_err() {
                                return;
                            }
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

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.io_timeout = Duration::from_millis(100);
    cfg.keepalive_interval = Some(Duration::from_millis(40));
    cfg.backoff.initial = Duration::from_millis(20);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let r1 = rs.next_record().await.unwrap().unwrap();
    assert_eq!(r1.envelope.sequence, 1);

    let r2 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("keepalive must keep stream alive until seq 2")
        .unwrap()
        .unwrap();
    assert_eq!(r2.envelope.sequence, 2);
    assert_eq!(
        conns.load(Ordering::SeqCst),
        1,
        "connection must stay alive past io_timeout without reconnecting"
    );
    assert!(
        info_probes.load(Ordering::SeqCst) >= 2,
        "expected >=2 INFO ID keepalive probes, got {}",
        info_probes.load(Ordering::SeqCst)
    );

    srv.abort();

    // 2. idle_timeout disconnects cleanly (Ok(None)) when stream stays silent.
    let (idle_port, idle_conns, idle_srv) =
        spawn_mock_seedlink_server(Vec::new(), None, false, None).await;
    let mut idle_cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", idle_port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    idle_cfg.io_timeout = Duration::from_millis(80);
    idle_cfg.keepalive_interval = Some(Duration::from_millis(25));
    idle_cfg.idle_timeout = Some(Duration::from_millis(90));

    let mut rs_idle = RecordStream::connect(idle_cfg).await.unwrap();
    let idle_res = tokio::time::timeout(Duration::from_millis(500), rs_idle.next_record())
        .await
        .expect("idle_timeout must disconnect cleanly within 500ms")
        .unwrap();
    assert!(idle_res.is_none(), "expected clean None on idle_timeout");
    assert_eq!(idle_conns.load(Ordering::SeqCst), 1);
    assert!(rs_idle.next_record().await.unwrap().is_none());

    idle_srv.abort();
}

#[tokio::test]
async fn diag_2a_shm_backfill_defers_state_checkpoint_until_yield() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2a.shm");
    let state_path = dir.path().join("diag_2a.state");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();

    let mut all_records = Vec::new();
    for seq in 1..=20u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    let (port, _conns, srv_handle) =
        spawn_mock_seedlink_server(all_records.clone(), None, false, None).await;

    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    // Overrun the 4-slot ring with sequences 3..=20 (SHM retains only 17..=20).
    for (seq, _, raw) in &all_records[2..20] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    // Consume only the first backfilled record (seq 3). Checkpointing must NOT have raced ahead to 20.
    let r3 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 3 must arrive")
        .unwrap()
        .unwrap();
    assert_eq!(r3.origin, StreamOrigin::Backfill);
    assert_eq!(r3.envelope.sequence, 3);
    assert_eq!(
        rs.last_sequence(),
        Some(3),
        "last_sequence must reflect yielded seq 3, not buffered tail seq 20"
    );
    assert_eq!(
        rs.stream_progress()[0].last_seq,
        3,
        "stream_progress must reflect yielded seq 3, not buffered tail seq 20"
    );

    rs.save_state(&state_path, StateFileFormat::V2).unwrap();
    let (loaded, warnings) = StateFile::load(&state_path).unwrap().unwrap();
    assert!(warnings.is_empty());
    assert_eq!(loaded.entries.len(), 1);
    assert_eq!(loaded.entries[0].station_id, "XX_TEST");
    assert_eq!(
        loaded.entries[0].sequence,
        Some(3),
        "saved StateFile must record seq 3, never unyielded backfill seq 20"
    );

    // Verify every subsequent record advances checkpoint by exactly 1. Sequences the SHM ring
    // still holds (17..=20 here) now come from the buffer as `Shm`; the rest from the backfill.
    for expected in 4..=20u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("backfill record must arrive")
            .unwrap()
            .unwrap();
        let origin = if expected >= 17 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected}");
        assert_eq!(rec.envelope.sequence, expected);
        assert_eq!(rs.last_sequence(), Some(expected));
        assert_eq!(rs.stream_progress()[0].last_seq, expected);
    }
    assert_eq!(rs.backfill_events(), 1);

    srv_handle.abort();
}

#[tokio::test]
async fn diag_2c_shm_overrun_backfill_is_cancel_safe_under_tokio_select() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2c.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let mut all_records = Vec::new();
    for seq in 1..=10u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Custom slow backfill server:
    // - Conn #1 delays HELLO by 120ms so select! cancels next_record() during connect/negotiate.
    // - Conn #2 replies immediately, sends seq 3..=4, then pauses 120ms before sending 5..=10 + END
    //   so select! cancels next_record() mid-stream while awaiting seq 5.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let stored = all_records.clone();
    let srv_handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                    if conn_idx == 1 {
                                        tokio::time::sleep(Duration::from_millis(120)).await;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (slow mock)".into(),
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
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    for (seq, sta, raw) in &stored {
                                        if *seq < min_seq {
                                            continue;
                                        }
                                        if *seq == 5 {
                                            tokio::time::sleep(Duration::from_millis(120)).await;
                                        }
                                        let bytes = V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    if fetch_only {
                                        let _ = tcp.write_all(b"END").await;
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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

    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    // Overrun the 4-slot ring with sequences 3..=10 (SHM holds 7..=10).
    for (seq, _, raw) in &all_records[2..10] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    // 1. Cancel next_record() via tokio::select! while backfill is still negotiating Conn #1.
    let cancelled_during_connect = tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(25)) => true,
        _ = rs.next_record() => false,
    };
    assert!(
        cancelled_during_connect,
        "select! control branch must cancel next_record() during slow backfill connect"
    );

    // Resuming next_record() must NOT lose OverrunGap; it must still backfill 3..=4.
    let r3 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 3 must arrive after connect cancellation")
        .unwrap()
        .unwrap();
    let r4 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 4 must arrive")
        .unwrap()
        .unwrap();
    assert_eq!(
        (r3.origin, r3.envelope.sequence),
        (StreamOrigin::Backfill, 3)
    );
    assert_eq!(
        (r4.origin, r4.envelope.sequence),
        (StreamOrigin::Backfill, 4)
    );

    // 2. Cancel next_record() via tokio::select! mid-backfill while waiting for seq 5.
    let conns_before_mid_cancel = conns.load(Ordering::SeqCst);
    let cancelled_mid_stream = tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(25)) => true,
        _ = rs.next_record() => false,
    };
    assert!(
        cancelled_mid_stream,
        "select! control branch must cancel next_record() while awaiting seq 5"
    );

    // Resuming next_record() must keep the same backfill connection and deliver 5..=10 cleanly.
    // 7..=10 are still in the ring, so they arrive from the buffer as `Shm`.
    let mut seqs = vec![1, 2, 3, 4];
    for expected in 5..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("backfill seq must arrive after mid-stream cancel")
            .unwrap()
            .unwrap();
        let origin = if expected >= 7 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected}");
        seqs.push(rec.envelope.sequence);
    }
    assert_eq!(seqs, (1..=10).collect::<Vec<u64>>());
    assert_eq!(
        conns.load(Ordering::SeqCst),
        conns_before_mid_cancel,
        "mid-stream cancel must reuse existing backfill_conn without reconnecting"
    );
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(rs.last_sequence(), Some(10));

    srv_handle.abort();
}

#[tokio::test]
async fn diag_2d_shm_backfill_retries_after_unexpected_eof_from_last_yielded_seq() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2d.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let mut all_records = Vec::new();
    for seq in 1..=11u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Mock server:
    // - Conn #1: sends seq 3, 4, 5 and drops TCP without sending END (UnexpectedEof).
    // - Conn #2: asserts resume starts at seq 6, sends 6..=10 and END.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let stored = all_records[0..10].to_vec();
    let srv_handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (flaky backfill)".into(),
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
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    if conn_idx == 1 {
                                        assert_eq!(min_seq, 3);
                                        for (seq, sta, raw) in
                                            stored.iter().filter(|(s, _, _)| (3..=5).contains(s))
                                        {
                                            let bytes =
                                                V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&bytes).await;
                                        }
                                        // Abrupt EOF mid-backfill (no END!)
                                        return;
                                    } else {
                                        assert_eq!(
                                            min_seq, 6,
                                            "backfill retry must resume from last yielded seq + 1"
                                        );
                                        for (seq, sta, raw) in
                                            stored.iter().filter(|(s, _, _)| *s >= min_seq)
                                        {
                                            let bytes =
                                                V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            if tcp.write_all(&bytes).await.is_err() {
                                                return;
                                            }
                                        }
                                        if fetch_only {
                                            let _ = tcp.write_all(b"END").await;
                                        }
                                        return;
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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

    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.backoff.initial = Duration::from_millis(20);
    cfg.backoff.max = Duration::from_millis(80);
    cfg.shm_poll_interval = Duration::from_millis(5);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    // Overrun the 4-slot ring with sequences 3..=10.
    for (seq, _, raw) in &all_records[2..10] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let mut got = vec![1, 2];
    for expected in 3..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("backfill must recover after UnexpectedEof retry")
            .unwrap()
            .unwrap();
        let origin = if expected >= 7 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected}");
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=10).collect::<Vec<u64>>());
    assert_eq!(conns.load(Ordering::SeqCst), 2);
    assert_eq!(rs.backfill_events(), 1);

    // Live SHM continues seamlessly at seq 11 after retried backfill completes.
    let (seq11, _, raw11) = &all_records[10];
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(*seq11, raw11.clone())
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();
    let r11 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 11 must arrive from SHM")
        .unwrap()
        .unwrap();
    assert_eq!(r11.origin, StreamOrigin::Shm);
    assert_eq!(r11.envelope.sequence, 11);
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 2);

    srv_handle.abort();
}

#[tokio::test]
async fn diag_2e_shm_post_backfill_does_not_thrash_spurious_overrun_gaps() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2e.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let mut all_records = Vec::new();
    for seq in 1..=15u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Backfill server holds 1..=10.
    let (port, conns, srv_handle) =
        spawn_mock_seedlink_server(all_records[0..10].to_vec(), None, false, None).await;

    for (seq, _, raw) in &all_records[0..2] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    // 1 real overrun (3..=10 into 4-slot ring).
    for (seq, _, raw) in &all_records[2..10] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    for expected in 3..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("backfill record must arrive")
            .unwrap()
            .unwrap();
        let origin = if expected >= 7 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected}");
        assert_eq!(rec.envelope.sequence, expected);
    }
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    // 2 subsequent single-packet SHM writes (11, then 12): both must yield as StreamOrigin::Shm
    // with ZERO additional backfill events or TCP connections.
    for (seq, _, raw) in &all_records[10..12] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("post-backfill SHM record must arrive")
            .unwrap()
            .unwrap();
        assert_eq!(rec.origin, StreamOrigin::Shm);
        assert_eq!(rec.envelope.sequence, *seq);
        assert_eq!(
            rs.backfill_events(),
            1,
            "single-packet SHM write after backfill must not trigger spurious OverrunGap backfill"
        );
        assert_eq!(conns.load(Ordering::SeqCst), 1);
    }

    // Also test explicit post-backfill OverrunGap suppression when multiple packets (<= ring cap)
    // arrive before the reader catches up after backfill:
    // Create a fresh reader on a second ring to force reader.try_read() -> OverrunGap after backfill.
    let shm_path2 = dir.path().join("diag_2e_burst.shm");
    let mut writer2 = ShmRingWriter::create(&shm_path2, 4, 4352).unwrap();
    for (seq, _, raw) in &all_records[0..2] {
        writer2
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }
    let mut rs2 = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path2,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();
    assert_eq!(
        rs2.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs2.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    for (seq, _, raw) in &all_records[2..10] {
        writer2
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }
    for expected in 3..=10u64 {
        let rec = rs2.next_record().await.unwrap().unwrap();
        assert_eq!(rec.envelope.sequence, expected);
    }
    assert_eq!(rs2.backfill_events(), 1);
    let conns_after_rs2_backfill = conns.load(Ordering::SeqCst);

    // Write 4 new packets (11..=14) before calling next_record():
    // reader.try_read() WILL return OverrunGap because head(14) - next_seq(7) = 7 > 4,
    // yet oldest surviving SHM frame is seq 11 == last_seq(10) + 1 (zero packets actually missed).
    for (seq, _, raw) in &all_records[10..14] {
        writer2
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }
    for expected in 11..=14u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs2.next_record())
            .await
            .expect("surviving SHM frames must yield without spurious backfill")
            .unwrap()
            .unwrap();
        assert_eq!(rec.origin, StreamOrigin::Shm);
        assert_eq!(rec.envelope.sequence, expected);
    }
    assert_eq!(rs2.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), conns_after_rs2_backfill);

    srv_handle.abort();
}

#[tokio::test]
async fn diag_2f_shm_startup_statefile_gap_triggers_backfill() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2f.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let mut all_records = Vec::new();
    for seq in 1..=11u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Pre-populate 4-slot SHM with 1..=10 BEFORE consumer attaches (SHM holds only 7..=10).
    for (seq, _, raw) in &all_records[0..10] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let (port, conns, srv_handle) =
        spawn_mock_seedlink_server(all_records[0..10].to_vec(), None, false, None).await;

    // 1. Seeded via apply_state_file (XX_TEST at seq 2): startup gap 3..=6 must trigger backfill.
    let cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    rs.apply_state_file(&StateFile::new(vec![StateEntry {
        station_id: "XX_TEST".into(),
        sequence: Some(2),
        timestamp: None,
    }]));

    let mut got = Vec::new();
    for expected in 3..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("startup backfill record must arrive")
            .unwrap()
            .unwrap();
        // The ring still holds 7..=10; those arrive from the buffer as `Shm`.
        let origin = if expected >= 7 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected}");
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (3..=10).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    // 2. Seeded directly via StreamConfig.last_seq = Some(2): also triggers startup backfill.
    let cfg_direct = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: Some(2),
            last_timestamp: None,
        }],
    );
    let mut rs_direct = RecordStream::connect(cfg_direct).await.unwrap();
    let first_direct = tokio::time::timeout(Duration::from_secs(2), rs_direct.next_record())
        .await
        .expect("direct last_seq startup backfill must yield seq 3")
        .unwrap()
        .unwrap();
    assert_eq!(first_direct.origin, StreamOrigin::Backfill);
    assert_eq!(first_direct.envelope.sequence, 3);
    assert_eq!(rs_direct.backfill_events(), 1);

    // 3. Control case: fresh attach with last_seq == None must NOT trigger backfill.
    let conns_before_fresh = conns.load(Ordering::SeqCst);
    let mut rs_fresh = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();
    let first_fresh = rs_fresh.next_record().await.unwrap().unwrap();
    assert_eq!(first_fresh.origin, StreamOrigin::Shm);
    assert_eq!(first_fresh.envelope.sequence, 7);
    assert_eq!(rs_fresh.backfill_events(), 0);
    assert_eq!(conns.load(Ordering::SeqCst), conns_before_fresh);

    srv_handle.abort();
}

#[tokio::test]
async fn diag_2g_shm_filters_by_configured_stations_and_selectors() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("diag_2g.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let frames = vec![
        (1u64, build_ms3("FDSN:XX_KEEP_00_B_H_Z", 1)),
        (2u64, build_ms3("FDSN:YY_DROP_00_B_H_Z", 2)),
        (3u64, build_ms3("FDSN:XX_KEEP_00_L_H_Z", 3)),
        (4u64, build_ms3("FDSN:XX_KEEP_00_B_H_N", 4)),
        (5u64, build_ms3("FDSN:XX_KEEP_00_B_H_Z", 5)),
    ];
    for (seq, raw) in &frames {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    // 1. Specific station + selector must yield only seq 1 and seq 5.
    let mut cfg_filtered = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: None,
        },
        vec![StreamConfig {
            station_id: "XX_KEEP".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg_filtered.shm_poll_interval = Duration::from_millis(5);
    let mut rs_filtered = RecordStream::connect(cfg_filtered).await.unwrap();
    let r1 = tokio::time::timeout(Duration::from_secs(1), rs_filtered.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let r2 = tokio::time::timeout(Duration::from_secs(1), rs_filtered.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        (r1.station_id.as_str(), r1.envelope.sequence),
        ("XX_KEEP", 1)
    );
    assert_eq!(
        (r2.station_id.as_str(), r2.envelope.sequence),
        ("XX_KEEP", 5)
    );
    // Filtered-out stations must not pollute stream_progress().
    let prog = rs_filtered.stream_progress();
    assert_eq!(prog.len(), 1);
    assert_eq!(prog[0].station_id, "XX_KEEP");
    assert_eq!(prog[0].last_seq, 5);
    // No further matching frames exist.
    assert!(
        tokio::time::timeout(Duration::from_millis(40), rs_filtered.next_record())
            .await
            .is_err()
    );

    // 2. Empty streams list passes all frames.
    let mut rs_empty = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: None,
        },
        vec![],
    ))
    .await
    .unwrap();
    let mut empty_seqs = Vec::new();
    for _ in 0..5 {
        empty_seqs.push(
            rs_empty
                .next_record()
                .await
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }
    assert_eq!(empty_seqs, vec![1, 2, 3, 4, 5]);

    // 3. Wildcard "*" with empty selectors passes all frames.
    let mut rs_wild = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: None,
        },
        vec![StreamConfig {
            station_id: "*".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();
    let mut wild_seqs = Vec::new();
    for _ in 0..5 {
        wild_seqs.push(
            rs_wild
                .next_record()
                .await
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }
    assert_eq!(wild_seqs, vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn shm_v3_backfill_handles_24bit_sequence_wraparound_above_16m() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("v3_wrap.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();

    // Sequences spanning the 24-bit SeedLink v3 wraparound boundary 0x00FF_FFFF -> 0x0100_0000.
    let base: u64 = 0x00FF_FFFD;
    let mut all_records = Vec::new();
    for offset in 0..10u64 {
        let seq = base + offset;
        let raw = build_ms2("XX", "TEST", offset as i32);
        all_records.push((seq, "XX_TEST".to_string(), raw));
    }

    // Mock SeedLink v3.1 server that replays from 1 packet BEFORE requested v3 sequence
    // (to also verify duplicate <= last_seq is still dropped while wrapped seqs are kept).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stored = all_records[0..9].to_vec();
    let srv_handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                    let hello = HelloResponse {
                                        software: "SeedLink v3.1 (wrap mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:3.1".into(), "CAP".into()],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if tcp.write_all(rep.to_wire_v3().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    // Send from index 1 (0x00FF_FFFE, duplicate of last_seq) through
                                    // index 8 (0x0100_0005) using 24-bit v3 wire sequences.
                                    for (seq, _, raw) in &stored[1..] {
                                        let bytes = V3Frame::Data {
                                            seq: v3_wire_seq(*seq),
                                            payload: raw.clone(),
                                        }
                                        .encode()
                                        .unwrap();
                                        if tcp.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    if fetch_only {
                                        let _ = tcp.write_all(b"END").await;
                                    }
                                    return;
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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

    // Write 0x00FF_FFFD and 0x00FF_FFFE to SHM and read both.
    for (seq, _, raw) in &all_records[0..2] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let mut backfill_ep = SeedLinkEndpoint::plaintext("127.0.0.1", port);
    backfill_ep.protocol = ProtocolPreference::PinV3;
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(backfill_ep)),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        0x00FF_FFFD
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        0x00FF_FFFE
    );

    // Overrun the 4-slot ring with 0x00FF_FFFF ..= 0x0100_0005 (7 records crossing 2^24).
    for (seq, _, raw) in &all_records[2..9] {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    // All 7 records must yield from v3 backfill with reconstructed 64-bit sequences (no wraparound drop).
    // The ring still holds the last four; those arrive from the buffer as `Shm`.
    let mut got = Vec::new();
    for expected in 0x00FF_FFFF..=0x0100_0005u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("v3 wrapped backfill record must not be dropped")
            .unwrap()
            .unwrap();
        let origin = if expected >= 0x0100_0002 {
            StreamOrigin::Shm
        } else {
            StreamOrigin::Backfill
        };
        assert_eq!(rec.origin, origin, "seq {expected:#x}");
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (0x00FF_FFFF..=0x0100_0005).collect::<Vec<u64>>());
    assert_eq!(rs.last_sequence(), Some(0x0100_0005));
    assert_eq!(rs.stream_progress()[0].last_seq, 0x0100_0005);
    assert_eq!(rs.backfill_events(), 1);

    // Next live SHM packet (0x0100_0006) resumes cleanly with zero duplicates and zero extra backfills.
    let (seq_live, _, raw_live) = &all_records[9];
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(*seq_live, raw_live.clone())
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();
    let rec_live = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("live post-wrap SHM record must arrive")
        .unwrap()
        .unwrap();
    assert_eq!(rec_live.origin, StreamOrigin::Shm);
    assert_eq!(rec_live.envelope.sequence, 0x0100_0006);
    assert_eq!(rs.last_sequence(), Some(0x0100_0006));
    assert_eq!(rs.backfill_events(), 1);

    srv_handle.abort();
}

#[tokio::test]
async fn review_mf1_wildcard_with_statefile_backfills_newly_seen_station() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("mf1_wildcard.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let all_records: Vec<(u64, String, Vec<u8>)> = (1..=10u64)
        .map(|s| {
            if s % 2 == 1 {
                (s, "XX_A".into(), build_ms3("FDSN:XX_A_00_B_H_Z", s as i32))
            } else {
                (s, "XX_B".into(), build_ms3("FDSN:XX_B_00_B_H_Z", s as i32))
            }
        })
        .collect();

    for (seq, _, raw) in &all_records {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    // Mock v4 server that enforces strict SeedLink v4 DATA/ENDFETCH start_seq semantics:
    // a bare `DATA` (start_seq == None) starts at head (sending 0 records), whereas `DATA <seq>`
    // delivers matching records with seq >= <seq>.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let records_srv = all_records.clone();
    let srv_handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let recs = records_srv.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = [0u8; 4096];
                let mut line_buf = Vec::new();
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    line_buf.extend_from_slice(&buf[..n]);
                    while let Some(pos) = line_buf.windows(2).position(|w| w == b"\r\n") {
                        let line = String::from_utf8_lossy(&line_buf[..pos + 2]).to_string();
                        line_buf.drain(..pos + 2);
                        for action in session.handle_command(&line) {
                            match action {
                                ServerAction::SendHello => {
                                    let resp = HelloResponse {
                                        software: "SeedLink v4.0 (mf1-mock)".into(),
                                        organization: "TEST".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
                                    };
                                    let _ = stream.write_all(resp.to_wire().as_bytes()).await;
                                }
                                ServerAction::SendReply(r) => {
                                    let wire = match session.protocol {
                                        ProtocolVersion::V3_1 => r.to_wire_v3(),
                                        ProtocolVersion::V4_0 => r.to_wire_v4(),
                                    };
                                    let _ = stream.write_all(wire.as_bytes()).await;
                                }
                                ServerAction::StartTransfer { .. } => {
                                    for (seq, sta, raw) in &recs {
                                        // First slot whose pattern matches claims the station.
                                        if let Some(slot) = session.slots.iter().find(|slot| {
                                            crust_slink_proto::glob_match(
                                                sta,
                                                &slot.station_pattern,
                                            )
                                        }) {
                                            // Mirror seedcrust: bare DATA (start_seq == None) starts at head -> 0 records.
                                            if let Some(start) = slot.start_seq
                                                && *seq >= start
                                            {
                                                let bytes =
                                                    V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                        .unwrap()
                                                        .encode()
                                                        .unwrap();
                                                let _ = stream.write_all(&bytes).await;
                                            }
                                        }
                                    }
                                    let _ = stream.write_all(b"END").await;
                                    return;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            });
        }
    });

    // Wildcard "*" subscription with StateFile containing only XX_A at seq 1:
    // startup gap (2..=6) includes newly seen station XX_B (seqs 2, 4, 6) which must be recovered.
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "*".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    rs.apply_state_file(&StateFile::new(vec![StateEntry {
        station_id: "XX_A".into(),
        sequence: Some(1),
        timestamp: None,
    }]));

    let mut got = Vec::new();
    for expected in 2..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("wildcard backfill must deliver newly seen XX_B records too")
            .unwrap()
            .unwrap();
        got.push((rec.envelope.sequence, rec.station_id));
        assert_eq!(got.last().unwrap().0, expected);
    }
    assert!(
        got.iter().any(|(s, sta)| *s == 2 && sta == "XX_B"),
        "newly seen XX_B seq 2 must be recovered via wildcard ENDFETCH: {got:?}"
    );
    assert!(
        got.iter().any(|(s, sta)| *s == 4 && sta == "XX_B"),
        "newly seen XX_B seq 4 must be recovered via wildcard ENDFETCH: {got:?}"
    );
    assert!(
        got.iter().any(|(s, sta)| *s == 6 && sta == "XX_B"),
        "newly seen XX_B seq 6 must be recovered via wildcard ENDFETCH: {got:?}"
    );
    assert_eq!(rs.backfill_events(), 1);

    srv_handle.abort();
}

#[tokio::test]
async fn review_mf2_overrun_gap_with_none_watermark_and_filtered_traffic_does_not_thrash() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("mf2_none_wm.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    // Fill the 4-slot SHM ring with YY_DROP frames before consumer connects.
    for seq in 1..=4u64 {
        let raw = build_ms3("FDSN:YY_DROP_00_B_H_Z", seq as i32);
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(seq, raw)
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    // Backfill server returns 0 matching records for XX_KEEP (END immediately).
    let (port, conns, srv_handle) = spawn_mock_seedlink_server(vec![], None, false, None).await;

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_KEEP".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    let mut rs = RecordStream::connect(cfg).await.unwrap();

    // Write 1 more YY_DROP frame (seq 5) BEFORE first next_record(), forcing OverrunGap with watermark == None.
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(5, build_ms3("FDSN:YY_DROP_00_B_H_Z", 5))
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();

    // Drive next_record briefly so the single initial OverrunGap + empty backfill completes and drains SHM.
    assert!(
        tokio::time::timeout(Duration::from_millis(80), rs.next_record())
            .await
            .is_err()
    );
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    // Subsequent YY_DROP writes (seqs 6, 7) followed by a matching XX_KEEP (seq 8) must NOT thrash backfill.
    for seq in 6..=7u64 {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(
                    seq,
                    build_ms3("FDSN:YY_DROP_00_B_H_Z", seq as i32),
                )
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
            )
            .unwrap();
    }
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(8, build_ms3("FDSN:XX_KEEP_00_B_H_Z", 8))
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();

    let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("XX_KEEP seq 8 must arrive directly over SHM")
        .unwrap()
        .unwrap();
    assert_eq!(rec.origin, StreamOrigin::Shm);
    assert_eq!(rec.station_id, "XX_KEEP");
    assert_eq!(rec.envelope.sequence, 8);
    assert_eq!(
        rs.backfill_events(),
        1,
        "none-watermark OverrunGap must not thrash backfill on subsequent writes"
    );
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    srv_handle.abort();
}

#[tokio::test]
async fn review_mf3_apply_state_file_ignores_unsubscribed_station_for_startup_gap() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("mf3_unsub_state.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
    let all_records: Vec<(u64, String, Vec<u8>)> = (1..=10u64)
        .map(|s| (s, "XX_A".into(), build_ms3("FDSN:XX_A_00_B_H_Z", s as i32)))
        .collect();
    for (seq, _, raw) in &all_records {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let (port, conns, srv_handle) =
        spawn_mock_seedlink_server(all_records.clone(), None, false, None).await;

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_A".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    rs.apply_state_file(&StateFile::new(vec![
        StateEntry {
            station_id: "XX_A".into(),
            sequence: Some(2),
            timestamp: None,
        },
        StateEntry {
            station_id: "YY_UNSUB".into(),
            sequence: Some(500),
            timestamp: None,
        },
    ]));

    // Unsubscribed YY_UNSUB (seq 500) must NOT advance last_seq past XX_A (seq 2).
    assert_eq!(rs.last_sequence(), Some(2));
    assert_eq!(rs.stream_progress().len(), 1);
    assert_eq!(rs.stream_progress()[0].station_id, "XX_A");

    // Startup gap 3..=6 must trigger backfill cleanly.
    let mut got = Vec::new();
    for expected in 3..=10u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("startup backfill must recover 3..=6 despite unsubscribed state entry")
            .unwrap()
            .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (3..=10).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    srv_handle.abort();
}

#[tokio::test]
async fn shm_auto_headroom_and_post_backfill_lookahead_cleanup() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("auto_headroom.shm");

    let mut writer = ShmRingWriter::create(&shm_path, 32, 4352).unwrap();
    let mut all_records = Vec::new();
    for seq in 1..=70u64 {
        let raw = build_ms3("FDSN:XX_HR_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_HR".to_string(), raw.clone()));
    }

    // Write 1..=32 into the 32-slot SHM ring, then let consumer read 1..=2.
    for (seq, _, raw) in all_records.iter().take(32) {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let (port, conns, srv_handle) =
        spawn_mock_seedlink_server(all_records.clone(), None, false, None).await;

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_HR".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    assert_eq!(cfg.shm_overrun_headroom, None);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    for expected in 1..=2u64 {
        let rec = rs.next_record().await.unwrap().unwrap();
        assert_eq!(rec.origin, StreamOrigin::Shm);
        assert_eq!(rec.envelope.sequence, expected);
    }

    // Overrun the 32-slot ring with sequences 33..=70 (head=70, ring retains 39..=70).
    // With auto headroom (32/4 = 8 slots), reset jumps to 70 - (32 - 8) = 46 instead of 38,
    // keeping an 8-slot safety margin while writer continues, AND post-backfill cleanup
    // clears any stale lookahead <= last_seq.
    for (seq, _, raw) in all_records.iter().skip(32) {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let mut got = vec![1u64, 2u64];
    for expected in 3..=70u64 {
        let rec = tokio::time::timeout(Duration::from_secs(3), rs.next_record())
            .await
            .expect("must recover 3..=70 without stall")
            .unwrap()
            .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=70).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    // Explicit shm_overrun_headroom is also honored cleanly.
    let mut cfg_explicit = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: None,
        },
        vec![],
    );
    cfg_explicit.shm_overrun_headroom = Some(4);
    let _rs_explicit = RecordStream::connect(cfg_explicit).await.unwrap();

    srv_handle.abort();
}

async fn next_record_under_select_ticks(
    rs: &mut RecordStream,
    tick_every: Duration,
    overall_timeout: Duration,
) -> Result<Option<crust_recordstream::StreamRecord>, String> {
    let deadline = tokio::time::Instant::now() + overall_timeout;
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + tick_every, tick_every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!(
                "next_record_under_select_ticks timed out after {}ms",
                overall_timeout.as_millis()
            ));
        }
        let remaining = deadline.saturating_duration_since(now);
        tokio::select! {
            biased;
            _ = tokio::time::sleep(remaining) => {
                return Err(format!(
                    "next_record_under_select_ticks timed out after {}ms",
                    overall_timeout.as_millis()
                ));
            }
            _ = ticker.tick() => {}
            res = rs.next_record() => {
                return res.map_err(|e| e.to_string());
            }
        }
    }
}

#[tokio::test]
async fn issue72_seedlink_backoff_and_slow_handshake_survive_select_cancellation() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Mutex;

    let r1 = build_ms3("FDSN:XX_S00_00_B_H_Z", 1);
    let r2 = build_ms3("FDSN:XX_S00_00_B_H_Z", 2);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let aborted_handshakes = Arc::new(AtomicUsize::new(0));
    let disconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let reconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let aborted_bg = Arc::clone(&aborted_handshakes);
    let disc_bg = Arc::clone(&disconnect_at);
    let reconn_bg = Arc::clone(&reconnect_at);
    let done_bg = Arc::clone(&test_done);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            if conn_idx == 2 {
                let mut g = reconn_bg.lock().await;
                if g.is_none() {
                    *g = Some(tokio::time::Instant::now());
                }
            }
            let r1 = r1.clone();
            let r2 = r2.clone();
            let aborted_bg = Arc::clone(&aborted_bg);
            let disc_bg = Arc::clone(&disc_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let mut in_handshake = true;

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    if conn_idx >= 2 {
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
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
                                    if conn_idx >= 2 {
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                    }
                                    if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                            aborted_bg.fetch_add(1, Ordering::SeqCst);
                                        }
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    in_handshake = false;
                                    let min_seq = session
                                        .slots
                                        .iter()
                                        .find(|s| s.station_pattern == "XX_S00")
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    if conn_idx == 1 {
                                        if min_seq <= 1 {
                                            let pkt =
                                                V4Frame::mseed_data(3, 1, "XX_S00", r1.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                        }
                                        tokio::time::sleep(Duration::from_millis(30)).await;
                                        *disc_bg.lock().await = Some(tokio::time::Instant::now());
                                        return;
                                    } else if min_seq <= 2 {
                                        let pkt = V4Frame::mseed_data(3, 2, "XX_S00", r2.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&pkt).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
                            }
                        }
                    }
                    match tcp.read(&mut tmp).await {
                        Ok(0) | Err(_) => {
                            if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                aborted_bg.fetch_add(1, Ordering::SeqCst);
                            }
                            return;
                        }
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    let streams: Vec<StreamConfig> = (0..6)
        .map(|i| StreamConfig {
            station_id: format!("XX_S{i:02}"),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        })
        .collect();

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        streams,
    );
    cfg.io_timeout = Duration::from_secs(3);
    cfg.backoff = crust_recordstream::BackoffPolicy {
        initial: Duration::from_millis(350),
        max: Duration::from_millis(700),
        multiplier: 2.0,
    };

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let rec1 = rs.next_record().await.unwrap().unwrap();
    assert_eq!(rec1.envelope.sequence, 1);

    let rec2 =
        next_record_under_select_ticks(&mut rs, Duration::from_millis(100), Duration::from_secs(4))
            .await
            .expect("seq 2 must arrive across 100ms select! cancellations")
            .expect("expected Some(rec2)");
    assert_eq!(rec2.envelope.sequence, 2);

    test_done.store(true, Ordering::SeqCst);
    srv.abort();

    let disc = disconnect_at.lock().await.expect("disconnect_at recorded");
    let reconn = reconnect_at.lock().await.expect("reconnect_at recorded");
    let elapsed = reconn.saturating_duration_since(disc);
    assert!(
        elapsed >= Duration::from_millis(300),
        "expected >=300ms backoff preserved under 100ms ticks, got {}ms",
        elapsed.as_millis()
    );
    assert_eq!(conns.load(Ordering::SeqCst), 2);
    assert_eq!(aborted_handshakes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn issue72_stalled_seedlink_honors_io_timeout_keepalive_and_idle_timeout_across_select_ticks()
{
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    // 1. Stalled SeedLink socket with io_timeout=300ms under 100ms select! ticks.
    {
        let r1 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);
        let r2 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 2);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
                let r1 = r1.clone();
                let r2 = r2.clone();
                let hold_bg = Arc::clone(&hold_bg);
                let done_bg = Arc::clone(&done_bg);

                tokio::spawn(async move {
                    let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (stalled mock)".into(),
                                            organization: "Test".into(),
                                            capabilities: vec!["SLPROTO:4.0".into()],
                                        };
                                        let _ = tcp.write_all(hello.to_wire().as_bytes()).await;
                                    }
                                    ServerAction::SendReply(rep) => {
                                        let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                    }
                                    ServerAction::StartTransfer { .. } => {
                                        if conn_idx == 1 {
                                            let pkt =
                                                V4Frame::mseed_data(3, 1, "XX_TEST", r1.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                            while !done_bg.load(Ordering::SeqCst) {
                                                hold_bg.notified().await;
                                            }
                                            return;
                                        } else {
                                            let pkt =
                                                V4Frame::mseed_data(3, 2, "XX_TEST", r2.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                        }
                                    }
                                    ServerAction::Close => return,
                                    ServerAction::VerifyAuth(_)
                                    | ServerAction::SendInfo { .. }
                                    | ServerAction::SendCat => {}
                                }
                            }
                        }
                        if done_bg.load(Ordering::SeqCst) {
                            return;
                        }
                        match tcp.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                });
            }
        });

        let mut cfg = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec!["00_B_H_Z".into()],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        cfg.io_timeout = Duration::from_millis(300);
        cfg.keepalive_interval = None;
        cfg.backoff.initial = Duration::from_millis(50);

        let mut rs = RecordStream::connect(cfg).await.unwrap();
        assert_eq!(
            rs.next_record().await.unwrap().unwrap().envelope.sequence,
            1
        );

        let rec2 = next_record_under_select_ticks(
            &mut rs,
            Duration::from_millis(100),
            Duration::from_millis(1500),
        )
        .await
        .expect("stalled SeedLink must hit 300ms io_timeout and deliver seq 2 under 100ms ticks")
        .expect("expected seq 2");
        assert_eq!(rec2.envelope.sequence, 2);
        assert_eq!(conns.load(Ordering::SeqCst), 2);

        test_done.store(true, Ordering::SeqCst);
        hold_notify.notify_waiters();
        srv.abort();
    }

    // 2. Quiet SeedLink socket with keepalive=220ms, io_timeout=400ms, idle_timeout=550ms under 100ms ticks.
    {
        let r1 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conns = Arc::new(AtomicUsize::new(0));
        let info_probes = Arc::new(AtomicUsize::new(0));
        let conns_bg = Arc::clone(&conns);
        let probes_bg = Arc::clone(&info_probes);

        let srv = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                conns_bg.fetch_add(1, Ordering::SeqCst);
                let probes_bg = Arc::clone(&probes_bg);
                let r1 = r1.clone();
                tokio::spawn(async move {
                    let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (quiet mock)".into(),
                                            organization: "Test".into(),
                                            capabilities: vec!["SLPROTO:4.0".into()],
                                        };
                                        let _ = tcp.write_all(hello.to_wire().as_bytes()).await;
                                    }
                                    ServerAction::SendReply(rep) => {
                                        let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                    }
                                    ServerAction::SendInfo { level, .. } => {
                                        probes_bg.fetch_add(1, Ordering::SeqCst);
                                        let json = format!(
                                            "{{\"software\":\"quiet\",\"item\":\"{level}\"}}"
                                        );
                                        let frame = V4Frame::json_info(1, json.into_bytes());
                                        let _ = tcp.write_all(&frame.encode().unwrap()).await;
                                    }
                                    ServerAction::StartTransfer { .. } => {
                                        let pkt = V4Frame::mseed_data(3, 1, "XX_TEST", r1.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        let _ = tcp.write_all(&pkt).await;
                                    }
                                    ServerAction::Close => return,
                                    ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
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

        let mut cfg = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec!["00_B_H_Z".into()],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        cfg.io_timeout = Duration::from_millis(400);
        cfg.keepalive_interval = Some(Duration::from_millis(220));
        cfg.idle_timeout = Some(Duration::from_millis(550));
        cfg.backoff.initial = Duration::from_millis(20);

        let mut rs = RecordStream::connect(cfg).await.unwrap();
        assert_eq!(
            rs.next_record().await.unwrap().unwrap().envelope.sequence,
            1
        );

        let idle_res = next_record_under_select_ticks(
            &mut rs,
            Duration::from_millis(100),
            Duration::from_millis(1500),
        )
        .await
        .expect("idle_timeout must fire within 1500ms under 100ms select! ticks");
        assert!(idle_res.is_none(), "expected Ok(None) on idle_timeout");
        assert_eq!(conns.load(Ordering::SeqCst), 1);
        assert!(
            info_probes.load(Ordering::SeqCst) >= 2,
            "expected >=2 INFO ID keepalive probes across 100ms ticks, got {}",
            info_probes.load(Ordering::SeqCst)
        );
        srv.abort();
    }

    // 3. Disconnect backoff capped by idle_timeout both under 100ms select! ticks and without ticks.
    {
        let r1 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conns = Arc::new(AtomicUsize::new(0));
        let conns_bg = Arc::clone(&conns);

        let srv = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                conns_bg.fetch_add(1, Ordering::SeqCst);
                let r1 = r1.clone();
                tokio::spawn(async move {
                    let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (disc mock)".into(),
                                            organization: "Test".into(),
                                            capabilities: vec!["SLPROTO:4.0".into()],
                                        };
                                        let _ = tcp.write_all(hello.to_wire().as_bytes()).await;
                                    }
                                    ServerAction::SendReply(rep) => {
                                        let _ = tcp.write_all(rep.to_wire_v4().as_bytes()).await;
                                    }
                                    ServerAction::StartTransfer { .. } => {
                                        let min_seq = session
                                            .slots
                                            .first()
                                            .and_then(|s| s.start_seq)
                                            .unwrap_or(0);
                                        if min_seq <= 1 {
                                            let pkt =
                                                V4Frame::mseed_data(3, 1, "XX_TEST", r1.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                            tokio::time::sleep(Duration::from_millis(20)).await;
                                            return;
                                        }
                                    }
                                    ServerAction::Close => return,
                                    ServerAction::VerifyAuth(_)
                                    | ServerAction::SendInfo { .. }
                                    | ServerAction::SendCat => {}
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

        let mut cfg = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec!["00_B_H_Z".into()],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        cfg.io_timeout = Duration::from_secs(2);
        cfg.idle_timeout = Some(Duration::from_millis(300));
        cfg.backoff = crust_recordstream::BackoffPolicy {
            initial: Duration::from_millis(1500),
            max: Duration::from_millis(3000),
            multiplier: 2.0,
        };

        let mut rs = RecordStream::connect(cfg.clone()).await.unwrap();
        assert_eq!(
            rs.next_record().await.unwrap().unwrap().envelope.sequence,
            1
        );

        let t0 = tokio::time::Instant::now();
        let tick_res = next_record_under_select_ticks(
            &mut rs,
            Duration::from_millis(100),
            Duration::from_millis(700),
        )
        .await
        .expect("idle_timeout must cap 1500ms backoff under 100ms select! ticks");
        assert!(tick_res.is_none());
        assert!(t0.elapsed() < Duration::from_millis(700));
        assert_eq!(conns.load(Ordering::SeqCst), 1);

        let mut rs_plain = RecordStream::connect(cfg).await.unwrap();
        assert_eq!(
            rs_plain
                .next_record()
                .await
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
            1
        );
        let t1 = tokio::time::Instant::now();
        let plain_res = tokio::time::timeout(Duration::from_millis(700), rs_plain.next_record())
            .await
            .expect("idle_timeout must cap 1500ms backoff without ticks")
            .unwrap();
        assert!(plain_res.is_none());
        assert!(t1.elapsed() < Duration::from_millis(700));
        assert_eq!(conns.load(Ordering::SeqCst), 2);
        srv.abort();
    }
}

#[tokio::test]
async fn issue72_shm_backfill_slow_handshake_backoff_and_io_timeout_survive_select_ticks() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::{Mutex, Notify};

    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("issue72_backfill_slow_hs.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();

    let mut all_records = Vec::new();
    for seq in 1..=8u64 {
        let raw = build_ms3("FDSN:XX_S00_00_B_H_Z", seq as i32);
        all_records.push((seq, "XX_S00".to_string(), raw));
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let aborted_handshakes = Arc::new(AtomicUsize::new(0));
    let disconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let reconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let hold_notify = Arc::new(Notify::new());
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let aborted_bg = Arc::clone(&aborted_handshakes);
    let disc_bg = Arc::clone(&disconnect_at);
    let reconn_bg = Arc::clone(&reconnect_at);
    let hold_bg = Arc::clone(&hold_notify);
    let done_bg = Arc::clone(&test_done);
    let stored = all_records.clone();

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            if conn_idx == 2 {
                let mut g = reconn_bg.lock().await;
                if g.is_none() {
                    *g = Some(tokio::time::Instant::now());
                }
            }
            let stored = stored.clone();
            let aborted_bg = Arc::clone(&aborted_bg);
            let disc_bg = Arc::clone(&disc_bg);
            let hold_bg = Arc::clone(&hold_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let mut in_handshake = true;

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    tokio::time::sleep(Duration::from_millis(25)).await;
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (slow backfill)".into(),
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
                                    tokio::time::sleep(Duration::from_millis(25)).await;
                                    if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                            aborted_bg.fetch_add(1, Ordering::SeqCst);
                                        }
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    in_handshake = false;
                                    let min_seq = session
                                        .slots
                                        .iter()
                                        .find(|s| s.station_pattern == "XX_S00")
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    if conn_idx == 1 {
                                        for (seq, sta, raw) in &stored {
                                            if *seq == 3 && *seq >= min_seq {
                                                let pkt =
                                                    V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                        .unwrap()
                                                        .encode()
                                                        .unwrap();
                                                let _ = tcp.write_all(&pkt).await;
                                                break;
                                            }
                                        }
                                        // Stall until the client's 300ms io_timeout closes the socket.
                                        tokio::select! {
                                            _ = hold_bg.notified() => return,
                                            _ = tcp.read(&mut tmp) => {
                                                let mut g = disc_bg.lock().await;
                                                if g.is_none() {
                                                    *g = Some(tokio::time::Instant::now());
                                                }
                                                return;
                                            }
                                        }
                                    } else {
                                        for (seq, sta, raw) in &stored {
                                            if *seq < min_seq {
                                                continue;
                                            }
                                            let pkt =
                                                V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            if tcp.write_all(&pkt).await.is_err() {
                                                return;
                                            }
                                        }
                                        if fetch_only {
                                            let _ = tcp.write_all(b"END").await;
                                        }
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
                            }
                        }
                    }
                    if done_bg.load(Ordering::SeqCst) {
                        return;
                    }
                    match tcp.read(&mut tmp).await {
                        Ok(0) | Err(_) => {
                            if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                aborted_bg.fetch_add(1, Ordering::SeqCst);
                            }
                            return;
                        }
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    for (seq, _, raw) in &all_records[0..2] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let streams: Vec<StreamConfig> = (0..6)
        .map(|i| StreamConfig {
            station_id: format!("XX_S{i:02}"),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        })
        .collect();

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        streams,
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    cfg.io_timeout = Duration::from_millis(300);
    cfg.backoff = crust_recordstream::BackoffPolicy {
        initial: Duration::from_millis(300),
        max: Duration::from_millis(600),
        multiplier: 2.0,
    };

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        2
    );

    for (seq, _, raw) in &all_records[2..8] {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    let mut got = vec![1u64, 2u64];
    for expected in 3..=8u64 {
        let rec = next_record_under_select_ticks(
            &mut rs,
            Duration::from_millis(100),
            Duration::from_secs(3),
        )
        .await
        .unwrap_or_else(|e| panic!("backfill seq {expected} failed under 100ms ticks: {e}"))
        .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }

    test_done.store(true, Ordering::SeqCst);
    hold_notify.notify_waiters();
    srv.abort();

    assert_eq!(got, (1..=8).collect::<Vec<u64>>());
    assert_eq!(conns.load(Ordering::SeqCst), 2);
    assert_eq!(aborted_handshakes.load(Ordering::SeqCst), 0);

    let disc = disconnect_at.lock().await.expect("disconnect_at recorded");
    let reconn = reconnect_at.lock().await.expect("reconnect_at recorded");
    let elapsed = reconn.saturating_duration_since(disc);
    assert!(
        elapsed >= Duration::from_millis(250),
        "expected >=250ms backfill backoff preserved across 100ms ticks, got {}ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn issue72_request_info_does_not_return_stale_keepalive_info_id_reply() {
    use tokio::sync::Notify;

    let r1 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);
    let r2 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 2);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let info_id_seen = Arc::new(Notify::new());
    let info_id_bg = Arc::clone(&info_id_seen);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let r1 = r1.clone();
            let r2 = r2.clone();
            let info_id_bg = Arc::clone(&info_id_bg);

            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (ka-interleave mock)".into(),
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
                                    if level == InfoLevel::Id {
                                        info_id_bg.notify_one();
                                        tokio::time::sleep(Duration::from_millis(40)).await;
                                        let frame = V4Frame::json_info(
                                            1,
                                            br#"{"software":"keepalive-id","item":"ID"}"#.to_vec(),
                                        );
                                        if tcp.write_all(&frame.encode().unwrap()).await.is_err() {
                                            return;
                                        }
                                    } else {
                                        let frame = V4Frame::json_info(
                                            2,
                                            br#"{"software":"streams-body","station":[{"id":"XX_TEST"}]}"#.to_vec(),
                                        );
                                        if tcp.write_all(&frame.encode().unwrap()).await.is_err() {
                                            return;
                                        }
                                        let pkt = V4Frame::mseed_data(3, 2, "XX_TEST", r2.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&pkt).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    let pkt = V4Frame::mseed_data(3, 1, "XX_TEST", r1.clone())
                                        .unwrap()
                                        .encode()
                                        .unwrap();
                                    if tcp.write_all(&pkt).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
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

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.io_timeout = Duration::from_secs(2);
    cfg.keepalive_interval = Some(Duration::from_millis(120));

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    assert_eq!(
        rs.next_record().await.unwrap().unwrap().envelope.sequence,
        1
    );

    // Trigger keepalive INFO ID send inside next_record(), then cancel immediately before reply arrives.
    tokio::select! {
        biased;
        _ = info_id_seen.notified() => {}
        res = rs.next_record() => {
            panic!("expected next_record() to be cancelled while awaiting keepalive INFO ID, got {res:?}");
        }
    }

    let info_bytes =
        tokio::time::timeout(Duration::from_secs(2), rs.request_info(InfoLevel::Streams))
            .await
            .expect("request_info must complete within 2s")
            .unwrap();
    let info_txt = String::from_utf8_lossy(&info_bytes);
    assert!(
        info_txt.contains("XX_TEST") && !info_txt.contains("keepalive-id"),
        "expected INFO STREAMS body rather than stale keepalive INFO ID reply, got: {info_txt}"
    );

    let rec2 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("seq 2 must arrive after request_info")
        .unwrap()
        .unwrap();
    assert_eq!(rec2.envelope.sequence, 2);

    srv.abort();
}

#[tokio::test]
async fn issue68_v3_corrupt_mseed_record_skipped_without_disconnect() {
    use std::sync::atomic::AtomicUsize;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let ms2_1 = build_ms2("XX", "TEST", 1);
    let ms2_3 = build_ms2("XX", "TEST", 3);

    let srv_handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conns_bg = Arc::clone(&conns_bg);
            let ms2_1 = ms2_1.clone();
            let ms2_3 = ms2_3.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut conn_idx = 0usize;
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
                                    if conn_idx == 0 {
                                        conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v3.1 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:3.1".into()],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let wire = rep.to_wire_v3();
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let mut payload_bytes = Vec::new();
                                    payload_bytes.extend_from_slice(
                                        &V3Frame::Data {
                                            seq: 1,
                                            payload: ms2_1.clone(),
                                        }
                                        .encode()
                                        .unwrap(),
                                    );
                                    payload_bytes.extend_from_slice(b"SL000002");
                                    payload_bytes.extend_from_slice(&vec![b'X'; 512]);
                                    payload_bytes.extend_from_slice(
                                        &V3Frame::Data {
                                            seq: 3,
                                            payload: ms2_3.clone(),
                                        }
                                        .encode()
                                        .unwrap(),
                                    );
                                    if tcp.write_all(&payload_bytes).await.is_err() {
                                        return;
                                    }
                                }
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

    let mut ep = SeedLinkEndpoint::plaintext("127.0.0.1", port);
    ep.protocol = ProtocolPreference::PinV3;
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.io_timeout = Duration::from_secs(1);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let r1 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r1.envelope.sequence, 1);

    let r3 = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .expect("must skip corrupt v3 record and yield seq 3")
        .unwrap()
        .unwrap();
    assert_eq!(r3.envelope.sequence, 3);
    assert_eq!(conns.load(Ordering::SeqCst), 1);
    assert_eq!(rs.last_sequence(), Some(3));

    srv_handle.abort();
}

#[tokio::test]
async fn issue68_v4_corrupt_mseed_record_skipped_and_advances_sequence_live_and_backfill() {
    use std::sync::atomic::AtomicU64;

    // Part A: live SeedLink v4 skips corrupt record, advances sequence past it on reconnect.
    let live_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_port = live_listener.local_addr().unwrap().port();
    let live_conns = Arc::new(AtomicUsize::new(0));
    let live_conns_bg = Arc::clone(&live_conns);
    let live_conn2_start = Arc::new(AtomicU64::new(u64::MAX));
    let live_conn2_start_bg = Arc::clone(&live_conn2_start);

    let live_srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = live_listener.accept().await {
            let live_conns_bg = Arc::clone(&live_conns_bg);
            let live_conn2_start_bg = Arc::clone(&live_conn2_start_bg);
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut conn_idx = 0usize;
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
                                    if conn_idx == 0 {
                                        conn_idx = live_conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let wire = rep.to_wire_v4();
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    if conn_idx == 1 {
                                        let valid10 = V4Frame::mseed_data(
                                            3,
                                            10,
                                            "XX_TEST",
                                            build_ms3("FDSN:XX_TEST_00_B_H_Z", 10),
                                        )
                                        .unwrap()
                                        .encode()
                                        .unwrap();
                                        let corrupt11 = V4Frame::Packet {
                                            format: b'3',
                                            subformat: b'D',
                                            seq: 11,
                                            station_id: "XX_TEST".into(),
                                            payload: vec![b'B'; 64],
                                        }
                                        .encode()
                                        .unwrap();
                                        let _ = tcp.write_all(&valid10).await;
                                        let _ = tcp.write_all(&corrupt11).await;
                                        let _ = tcp.shutdown().await;
                                        return;
                                    }
                                    let start_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    if conn_idx == 2 {
                                        live_conn2_start_bg.store(start_seq, Ordering::SeqCst);
                                    }
                                    let seq = start_seq.max(12);
                                    let valid_next = V4Frame::mseed_data(
                                        3,
                                        seq,
                                        "XX_TEST",
                                        build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32),
                                    )
                                    .unwrap()
                                    .encode()
                                    .unwrap();
                                    if tcp.write_all(&valid_next).await.is_err() {
                                        return;
                                    }
                                }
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

    let mut live_cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", live_port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    live_cfg.backoff.initial = Duration::from_millis(15);
    live_cfg.backoff.max = Duration::from_millis(40);
    live_cfg.io_timeout = Duration::from_secs(1);

    let mut live_rs = RecordStream::connect(live_cfg).await.unwrap();
    let r10 = tokio::time::timeout(Duration::from_secs(2), live_rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r10.envelope.sequence, 10);

    let r12 = tokio::time::timeout(Duration::from_secs(2), live_rs.next_record())
        .await
        .expect("must skip corrupt v4 seq 11 and resume at seq 12")
        .unwrap()
        .unwrap();
    assert_eq!(r12.envelope.sequence, 12);
    assert_eq!(live_conn2_start.load(Ordering::SeqCst), 12);
    assert_eq!(live_conns.load(Ordering::SeqCst), 2);
    live_srv.abort();

    // Part B: shm:// backfill skips corrupt v4 records, advances sequence across reconnect,
    // and completes the episode when END trails a corrupt last record.
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("wave_issue68.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 32, 4352).unwrap();

    let all_records: Vec<(u64, Vec<u8>)> = (1..=70u64)
        .map(|seq| (seq, build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32)))
        .collect();
    for (seq, raw) in all_records.iter().take(32) {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let bf_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bf_port = bf_listener.local_addr().unwrap().port();
    let bf_conns = Arc::new(AtomicUsize::new(0));
    let bf_conns_bg = Arc::clone(&bf_conns);
    let bf_conn2_start = Arc::new(AtomicU64::new(u64::MAX));
    let bf_conn2_start_bg = Arc::clone(&bf_conn2_start);
    let bf_records = all_records.clone();

    let bf_srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = bf_listener.accept().await {
            let bf_conns_bg = Arc::clone(&bf_conns_bg);
            let bf_conn2_start_bg = Arc::clone(&bf_conn2_start_bg);
            let bf_records = bf_records.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut conn_idx = 0usize;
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
                                    if conn_idx == 0 {
                                        conn_idx = bf_conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let wire = rep.to_wire_v4();
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let start_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    if conn_idx == 1 {
                                        // Send 3..=9 valid, then corrupt 10, then drop TCP.
                                        for seq in start_seq..=10u64 {
                                            let frame = if seq == 10 {
                                                V4Frame::Packet {
                                                    format: b'3',
                                                    subformat: b'D',
                                                    seq,
                                                    station_id: "XX_TEST".into(),
                                                    payload: vec![b'B'; 64],
                                                }
                                            } else {
                                                let (_, raw) = &bf_records[(seq - 1) as usize];
                                                V4Frame::mseed_data(3, seq, "XX_TEST", raw.clone())
                                                    .unwrap()
                                            };
                                            let _ = tcp.write_all(&frame.encode().unwrap()).await;
                                        }
                                        let _ = tcp.shutdown().await;
                                        return;
                                    }

                                    if conn_idx == 2 {
                                        bf_conn2_start_bg.store(start_seq, Ordering::SeqCst);
                                    }
                                    // Send start_seq..=45 valid, then corrupt 46, then END (lookahead starts at 47 with auto headroom).
                                    let mut batch = Vec::new();
                                    for seq in start_seq..=46u64 {
                                        let frame = if seq == 46 {
                                            V4Frame::Packet {
                                                format: b'3',
                                                subformat: b'D',
                                                seq,
                                                station_id: "XX_TEST".into(),
                                                payload: vec![b'B'; 64],
                                            }
                                        } else {
                                            let (_, raw) = &bf_records[(seq - 1) as usize];
                                            V4Frame::mseed_data(3, seq, "XX_TEST", raw.clone())
                                                .unwrap()
                                        };
                                        batch.extend_from_slice(&frame.encode().unwrap());
                                    }
                                    batch.extend_from_slice(b"END");
                                    let _ = tcp.write_all(&batch).await;
                                }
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

    let mut bf_cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", bf_port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    bf_cfg.shm_poll_interval = Duration::from_millis(5);
    bf_cfg.backoff.initial = Duration::from_millis(15);
    bf_cfg.backoff.max = Duration::from_millis(40);

    let mut bf_rs = RecordStream::connect(bf_cfg).await.unwrap();
    let mut got = Vec::new();
    for expected in 1..=2u64 {
        let rec = bf_rs.next_record().await.unwrap().unwrap();
        assert_eq!(rec.origin, StreamOrigin::Shm);
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }

    for (seq, raw) in all_records.iter().skip(32) {
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(*seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
    }

    let mut expected_after: Vec<u64> = (3..=9).chain(11..=45).chain(47..=70).collect();
    for expected in expected_after.drain(..) {
        let rec = tokio::time::timeout(Duration::from_secs(3), bf_rs.next_record())
            .await
            .expect("backfill + shm must skip corrupt records and complete without stall")
            .unwrap()
            .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
        got.push(rec.envelope.sequence);
    }
    let expected_all: Vec<u64> = (1..=9).chain(11..=45).chain(47..=70).collect();
    assert_eq!(got, expected_all);
    assert_eq!(bf_conn2_start.load(Ordering::SeqCst), 11);
    assert_eq!(bf_conns.load(Ordering::SeqCst), 2);

    bf_srv.abort();
}

#[tokio::test]
async fn issue68_post_handshake_disconnect_applies_exponential_backoff_until_valid_record() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let timestamps = Arc::new(std::sync::Mutex::new(Vec::<tokio::time::Instant>::new()));
    let timestamps_bg = Arc::clone(&timestamps);

    let srv_handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conns_bg = Arc::clone(&conns_bg);
            let timestamps_bg = Arc::clone(&timestamps_bg);
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut conn_idx = 0usize;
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
                                    if conn_idx == 0 {
                                        conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                        timestamps_bg
                                            .lock()
                                            .unwrap()
                                            .push(tokio::time::Instant::now());
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    let wire = rep.to_wire_v4();
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    match conn_idx {
                                        1..=3 => {
                                            let _ = tcp.shutdown().await;
                                            return;
                                        }
                                        4 => {
                                            let valid1 = V4Frame::mseed_data(
                                                3,
                                                1,
                                                "XX_TEST",
                                                build_ms3("FDSN:XX_TEST_00_B_H_Z", 1),
                                            )
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                            let _ = tcp.write_all(&valid1).await;
                                            let _ = tcp.shutdown().await;
                                            return;
                                        }
                                        _ => {
                                            let valid2 = V4Frame::mseed_data(
                                                3,
                                                2,
                                                "XX_TEST",
                                                build_ms3("FDSN:XX_TEST_00_B_H_Z", 2),
                                            )
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                            if tcp.write_all(&valid2).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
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

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.backoff.initial = Duration::from_millis(60);
    cfg.backoff.max = Duration::from_millis(400);
    cfg.backoff.multiplier = 2.0;
    cfg.io_timeout = Duration::from_secs(1);

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let r1 = tokio::time::timeout(Duration::from_secs(3), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r1.envelope.sequence, 1);

    let r2 = tokio::time::timeout(Duration::from_secs(3), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r2.envelope.sequence, 2);

    let times = timestamps.lock().unwrap().clone();
    assert_eq!(
        times.len(),
        5,
        "expected 5 connections, got {}",
        times.len()
    );
    let gap23 = times[2].duration_since(times[1]);
    let gap34 = times[3].duration_since(times[2]);
    let gap45 = times[4].duration_since(times[3]);
    assert!(
        gap23 >= Duration::from_millis(95),
        "expected exponential backoff (~120ms) between conn 2 and 3 without valid record reset, got {gap23:?}"
    );
    assert!(
        gap34 >= Duration::from_millis(180),
        "expected exponential backoff (~240ms) between conn 3 and 4 without valid record reset, got {gap34:?}"
    );
    assert!(
        gap45 < Duration::from_millis(160),
        "expected reset backoff (~60ms) between conn 4 and 5 after valid record delivery, got {gap45:?}"
    );

    srv_handle.abort();
}

#[tokio::test]
async fn issue69_connect_info_only_fetches_info_without_station_data_or_end() {
    use tokio::sync::Notify;

    let shm_dir = TempDir::new().unwrap();
    let shm_cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_dir.path().join("rejected.shm"),
            backfill: None,
        },
        vec![],
    );
    assert!(matches!(
        RecordStream::connect_info_only(shm_cfg).await,
        Err(RecordStreamError::InvalidConfig(_))
    ));

    async fn spawn_recording_server(
        v3_only: bool,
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
                tokio::spawn(async move {
                    let mut session = ServerSession::new(!v3_only).with_single_station("XX_TEST");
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
                                        let caps = if v3_only {
                                            vec!["SLPROTO:3.1".into(), "CAP".into()]
                                        } else {
                                            vec![
                                                "SLPROTO:3.1".into(),
                                                "SLPROTO:4.0".into(),
                                                "CAP".into(),
                                                "AUTH:USERPASS".into(),
                                            ]
                                        };
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (mock)".into(),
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
                                    ServerAction::VerifyAuth(creds) => {
                                        if !is_seedlink_client {
                                            return;
                                        }
                                        recorded_bg.lock().unwrap().push(trimmed.clone());
                                        let ok = creds.to_wire_arg().ok().as_deref()
                                            == Some("USERPASS alice secret");
                                        let rep = session.set_authenticated(ok);
                                        if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err()
                                        {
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
                                                let xml = format!("<seedlink level=\"{level}\"/>");
                                                for frame in
                                                    chunk_v3_info_xml(xml.as_bytes()).unwrap()
                                                {
                                                    let _ = tcp
                                                        .write_all(&frame.encode().unwrap())
                                                        .await;
                                                }
                                            }
                                            ProtocolVersion::V4_0 => {
                                                let json = format!(
                                                    "{{\"software\":\"info-only-v4\",\"item\":\"{level}\"}}"
                                                );
                                                let frame =
                                                    V4Frame::json_info(1, json.into_bytes());
                                                let _ =
                                                    tcp.write_all(&frame.encode().unwrap()).await;
                                            }
                                        }
                                    }
                                    ServerAction::Close => {
                                        if is_seedlink_client {
                                            recorded_bg.lock().unwrap().push(trimmed.clone());
                                            bye_notify_bg.notify_waiters();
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

    let forbidden = [
        "STATION", "SELECT", "DATA", "FETCH", "TIME", "END", "ENDFETCH", "BATCH",
    ];

    // 1) V4 + AUTH + batch_mode/dialup configured -> info-only skips all stream negotiation
    let (v4_port, v4_cmds, v4_bye, v4_srv) = spawn_recording_server(false).await;
    let mut v4_ep = SeedLinkEndpoint::plaintext("127.0.0.1", v4_port);
    v4_ep.protocol = ProtocolPreference::PinV4;
    v4_ep.auth = Some(AuthCredentials::UserPass {
        username: "alice".into(),
        password: "secret".into(),
    });
    let mut v4_cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(v4_ep),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: Some(10),
            last_timestamp: None,
        }],
    );
    v4_cfg.batch_mode = true;
    v4_cfg.dialup = true;
    v4_cfg.io_timeout = Duration::from_secs(2);

    let mut v4_rs = RecordStream::connect_info_only(v4_cfg).await.unwrap();
    assert_eq!(v4_rs.protocol_version(), Some(ProtocolVersion::V4_0));
    let v4_info = v4_rs.request_info(InfoLevel::Streams).await.unwrap();
    assert!(
        String::from_utf8_lossy(&v4_info).contains("info-only-v4"),
        "unexpected v4 INFO payload"
    );
    assert!(matches!(
        v4_rs.next_record().await,
        Err(RecordStreamError::InvalidConfig(_))
    ));
    v4_rs.close().await;
    let _ = tokio::time::timeout(Duration::from_secs(1), v4_bye.notified()).await;
    let seen_v4 = v4_cmds.lock().unwrap().clone();
    assert!(seen_v4.iter().any(|c| c == "HELLO"));
    assert!(seen_v4.iter().any(|c| c == "SLPROTO 4.0"));
    assert!(seen_v4.iter().any(|c| c.starts_with("USERAGENT ")));
    assert!(seen_v4.iter().any(|c| c == "AUTH USERPASS alice secret"));
    assert!(seen_v4.iter().any(|c| c == "INFO STREAMS"));
    assert!(seen_v4.iter().any(|c| c == "BYE"));
    for cmd in &seen_v4 {
        let verb = cmd.split_ascii_whitespace().next().unwrap_or("");
        assert!(
            !forbidden.contains(&verb),
            "forbidden command {cmd:?} sent on info-only v4 stream: {seen_v4:?}"
        );
    }
    v4_srv.abort();

    // 2) V3 PinV3 + batch_mode -> info-only skips BATCH and STATION/SELECT/DATA/END
    let (v3_port, v3_cmds, v3_bye, v3_srv) = spawn_recording_server(true).await;
    let mut v3_ep = SeedLinkEndpoint::plaintext("127.0.0.1", v3_port);
    v3_ep.protocol = ProtocolPreference::PinV3;
    let mut v3_cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(v3_ep),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["BHZ".into()],
            last_seq: Some(5),
            last_timestamp: None,
        }],
    );
    v3_cfg.batch_mode = true;
    v3_cfg.io_timeout = Duration::from_secs(2);

    let mut v3_rs = RecordStream::connect_info_only(v3_cfg).await.unwrap();
    assert_eq!(v3_rs.protocol_version(), Some(ProtocolVersion::V3_1));
    let v3_info = v3_rs.request_info(InfoLevel::Streams).await.unwrap();
    assert!(String::from_utf8_lossy(&v3_info).contains("STREAMS"));
    assert!(matches!(
        v3_rs.next_record().await,
        Err(RecordStreamError::InvalidConfig(_))
    ));
    v3_rs.close().await;
    let _ = tokio::time::timeout(Duration::from_secs(1), v3_bye.notified()).await;
    let seen_v3 = v3_cmds.lock().unwrap().clone();
    assert!(seen_v3.iter().any(|c| c == "HELLO"));
    assert!(seen_v3.iter().any(|c| c == "INFO STREAMS"));
    assert!(seen_v3.iter().any(|c| c == "BYE"));
    for cmd in &seen_v3 {
        let verb = cmd.split_ascii_whitespace().next().unwrap_or("");
        assert!(
            !forbidden.contains(&verb),
            "forbidden command {cmd:?} sent on info-only v3 stream: {seen_v3:?}"
        );
    }
    v3_srv.abort();
}

#[tokio::test]
async fn issue69_request_info_enforces_pending_records_cap() {
    async fn spawn_flood_on_info_server(count: usize) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let ms3 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);

        let handle = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let ms3 = ms3.clone();
                tokio::spawn(async move {
                    let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                    let mut is_seedlink_client = false;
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
                                        is_seedlink_client = true;
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (mock)".into(),
                                            organization: "Test".into(),
                                            capabilities: vec![
                                                "SLPROTO:3.1".into(),
                                                "SLPROTO:4.0".into(),
                                                "CAP".into(),
                                            ],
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
                                        let wire = rep.to_wire_v4();
                                        if tcp.write_all(wire.as_bytes()).await.is_err() {
                                            return;
                                        }
                                    }
                                    ServerAction::SendInfo { .. } => {
                                        if !is_seedlink_client {
                                            return;
                                        }
                                        // Flood waveform frames without sending INFO reply
                                        for seq in 1..=(count as u64) {
                                            let frame =
                                                V4Frame::mseed_data(3, seq, "XX_TEST", ms3.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            if tcp.write_all(&frame).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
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
        (port, handle)
    }

    // Subcase A: record-count cap (3)
    let (port_a, srv_a) = spawn_flood_on_info_server(10).await;
    let mut cfg_a = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port_a)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg_a.io_timeout = Duration::from_secs(2);
    cfg_a.max_info_pending_records = 3;
    cfg_a.max_info_pending_bytes = 1024 * 1024;

    let mut rs_a = RecordStream::connect(cfg_a).await.unwrap();
    let res_a = tokio::time::timeout(Duration::from_secs(2), rs_a.request_info(InfoLevel::Id))
        .await
        .expect("must abort cleanly at max_info_pending_records=3");
    assert!(
        matches!(
            res_a,
            Err(RecordStreamError::BufferLimitExceeded { max_records: 3, .. })
        ),
        "expected BufferLimitExceeded(max_records: 3), got {res_a:?}"
    );
    srv_a.abort();

    // Subcase B: byte cap (100 bytes; even 2 waveform records exceed 100 bytes)
    let (port_b, srv_b) = spawn_flood_on_info_server(10).await;
    let mut cfg_b = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port_b)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg_b.io_timeout = Duration::from_secs(2);
    cfg_b.max_info_pending_records = 100;
    cfg_b.max_info_pending_bytes = 100;

    let mut rs_b = RecordStream::connect(cfg_b).await.unwrap();
    let res_b = tokio::time::timeout(Duration::from_secs(2), rs_b.request_info(InfoLevel::Id))
        .await
        .expect("must abort cleanly at max_info_pending_bytes=100");
    assert!(
        matches!(
            res_b,
            Err(RecordStreamError::BufferLimitExceeded { max_bytes: 100, .. })
        ),
        "expected BufferLimitExceeded(max_bytes: 100), got {res_b:?}"
    );
    srv_b.abort();
}

#[tokio::test]
async fn issue69_request_info_enforces_overall_io_timeout_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let ms3 = build_ms3("FDSN:XX_TEST_00_B_H_Z", 1);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let ms3 = ms3.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut is_seedlink_client = false;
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
                                    is_seedlink_client = true;
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if !is_seedlink_client {
                                        return;
                                    }
                                    let wire = rep.to_wire_v4();
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { .. } => {
                                    if !is_seedlink_client {
                                        return;
                                    }
                                    // Trickle 1 waveform record every 60ms (< 250ms io_timeout) without INFO reply.
                                    for seq in 1..=20u64 {
                                        tokio::time::sleep(Duration::from_millis(60)).await;
                                        let frame =
                                            V4Frame::mseed_data(3, seq, "XX_TEST", ms3.clone())
                                                .unwrap()
                                                .encode()
                                                .unwrap();
                                        if tcp.write_all(&frame).await.is_err() {
                                            return;
                                        }
                                    }
                                }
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

    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.io_timeout = Duration::from_millis(250);
    cfg.max_info_pending_records = 1000;
    cfg.max_info_pending_bytes = 1024 * 1024;

    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let started = tokio::time::Instant::now();
    let res = tokio::time::timeout(Duration::from_millis(800), rs.request_info(InfoLevel::Id))
        .await
        .expect("overall io_timeout deadline must fire within 800ms despite 60ms packet trickle");
    let elapsed = started.elapsed();

    assert!(
        matches!(
            res,
            Err(RecordStreamError::Io(ref e)) if e.kind() == std::io::ErrorKind::TimedOut
        ),
        "expected Io(TimedOut), got {res:?} in {elapsed:?}"
    );
    assert!(elapsed < Duration::from_millis(800), "elapsed {elapsed:?}");
    srv.abort();
}

/// `tracing` WARN/INFO lines captured for the lifetime of the returned guard.
#[derive(Clone, Default)]
struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
    type Writer = LogBuf;
    fn make_writer(&'a self) -> LogBuf {
        self.clone()
    }
}

/// New-ring SHM holding seq 1..=5 plus a mock server (seq 1..=5) advertising `server_epoch`;
/// the checkpoint says `state_epoch` / `last_seq`. Returns the stream before any record is read.
async fn epoch_fixture(
    dir: &TempDir,
    state_epoch: Option<&str>,
    server_epoch: Option<&'static str>,
    last_seq: u64,
) -> (RecordStream, tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
    epoch_fixture_with(dir, "XX_TEST", 0, state_epoch, server_epoch, last_seq).await
}

/// As [`epoch_fixture`], with a chosen stream `station_id` and a server that drops its first
/// `fail_first_conns` connections.
async fn epoch_fixture_with(
    dir: &TempDir,
    station_id: &str,
    fail_first_conns: usize,
    state_epoch: Option<&str>,
    server_epoch: Option<&'static str>,
    last_seq: u64,
) -> (RecordStream, tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
    let shm_path = dir.path().join("epoch.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let mut records = Vec::new();
    for seq in 1..=5u64 {
        let raw = build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32);
        writer
            .write_frame(
                &WaveformEnvelope::from_mseed_record(seq, raw.clone())
                    .unwrap()
                    .to_ipc_frame()
                    .unwrap(),
            )
            .unwrap();
        records.push((seq, "XX_TEST".to_string(), raw));
    }
    let (port, conns, srv) = spawn_mock_seedlink_server_with_epoch(
        records,
        None,
        false,
        None,
        server_epoch,
        fail_first_conns,
    )
    .await;
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: station_id.into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.check_ring_epoch = true;
    // A failed probe is retried after one backoff step; keep that short for the tests.
    cfg.backoff.initial = Duration::from_millis(50);
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut state = StateFile::new(vec![StateEntry {
        station_id: "XX_TEST".into(),
        sequence: Some(last_seq),
        timestamp: None,
    }]);
    state.ring_epoch = state_epoch.map(str::to_string);
    rs.apply_state_file(&state);
    (rs, srv, conns)
}

#[tokio::test]
async fn ring_reset_epoch_change_resumes_from_oldest_and_warns() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let (mut rs, srv, _conns) = epoch_fixture(
        &dir,
        Some("e1e1e1e1e1e1e1e1"),
        Some("e2e2e2e2e2e2e2e2"),
        5_000_000,
    )
    .await;

    // Without the epoch check every new-ring frame (seq <= 5_000_000) would be dropped as already seen.
    for expected in 1..=5u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("records of the recreated ring must not be dropped")
            .unwrap()
            .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
    }
    assert_eq!(rs.last_sequence(), Some(5));

    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let line = text
        .lines()
        .find(|l| l.contains("ring_reset"))
        .expect("WARN ring_loss kind=ring_reset");
    assert!(
        line.contains("WARN")
            && line.contains("e1e1e1e1e1e1e1e1")
            && line.contains("e2e2e2e2e2e2e2e2")
    );

    // The new epoch is checkpointed with the new watermark.
    let state_path = dir.path().join("out.state");
    rs.save_state(&state_path, StateFileFormat::V2).unwrap();
    let (saved, _) = StateFile::load(&state_path).unwrap().unwrap();
    assert_eq!(saved.ring_epoch.as_deref(), Some("e2e2e2e2e2e2e2e2"));
    assert_eq!(saved.entries[0].sequence, Some(5));
    srv.abort();
}

#[tokio::test]
async fn ring_reset_keeps_wildcard_checkpoint_at_zero_so_a_restart_backfills() {
    let dir = TempDir::new().unwrap();
    let (mut rs, srv, _conns) = epoch_fixture_with(
        &dir,
        "*",
        0,
        Some("e1e1e1e1e1e1e1e1"),
        Some("e2e2e2e2e2e2e2e2"),
        5_000_000,
    )
    .await;
    let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rec.envelope.sequence, 1);

    // `None` here would restart with no backfill and lose what the new ring still holds.
    let wild = rs.wildcard_state_entries();
    assert_eq!(wild.len(), 1);
    assert_eq!(wild[0].sequence, Some(0));
    srv.abort();
}

#[tokio::test]
async fn failed_epoch_probe_is_retried_instead_of_forgotten() {
    let dir = TempDir::new().unwrap();
    // The first connection (the probe) is dropped; the second one answers with a new epoch.
    let (mut rs, srv, _conns) = epoch_fixture_with(
        &dir,
        "XX_TEST",
        1,
        Some("e1e1e1e1e1e1e1e1"),
        Some("e2e2e2e2e2e2e2e2"),
        5_000_000,
    )
    .await;
    // Without a retry the new ring's frames (seq <= 5_000_000) are dropped as already seen.
    for expected in 1..=5u64 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("the epoch probe must be retried after a failure")
            .unwrap()
            .unwrap();
        assert_eq!(rec.envelope.sequence, expected);
    }
    srv.abort();
}

#[tokio::test]
async fn unchanged_epoch_resumes_normally() {
    let dir = TempDir::new().unwrap();
    let (mut rs, srv, conns) =
        epoch_fixture(&dir, Some("e1e1e1e1e1e1e1e1"), Some("e1e1e1e1e1e1e1e1"), 3).await;
    let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((rec.origin, rec.envelope.sequence), (StreamOrigin::Shm, 4));
    assert_eq!(rs.backfill_events(), 0);
    assert_eq!(
        conns.load(Ordering::SeqCst),
        1,
        "only the INFO probe connects"
    );
    srv.abort();
}

#[tokio::test]
async fn missing_epochs_fall_back_without_reset_and_are_learned() {
    // Old state file (no epoch) and old server (no ring_epoch): behave exactly as before.
    let dir = TempDir::new().unwrap();
    let (mut rs, srv, _) = epoch_fixture(&dir, None, None, 3).await;
    let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rec.envelope.sequence, 4);
    srv.abort();

    // Old state file, new server: the epoch is adopted without a reset.
    let dir = TempDir::new().unwrap();
    let (mut rs, srv, _) = epoch_fixture(&dir, None, Some("e2e2e2e2e2e2e2e2"), 3).await;
    let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rec.envelope.sequence, 4);
    let state_path = dir.path().join("out.state");
    rs.save_state(&state_path, StateFileFormat::V2).unwrap();
    let (saved, _) = StateFile::load(&state_path).unwrap().unwrap();
    assert_eq!(saved.ring_epoch.as_deref(), Some("e2e2e2e2e2e2e2e2"));
    srv.abort();
}

/// The seedcrust waveform writer restarts and recreates the `shm://` ring at the same path.
/// The reader reattaches and reports `OverrunGap { missed: 0 }` (missed = unknown), so the client
/// must reconcile by payload sequence.
mod writer_restart {
    use super::*;
    use crust_recordstream::StreamRecord;

    const SID: &str = "FDSN:XX_TEST_00_B_H_Z";

    fn publish(writer: &mut ShmRingWriter, seq: u64) {
        let raw = build_ms3(SID, seq as i32);
        let env = WaveformEnvelope::from_mseed_record(seq, raw).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }

    fn stored(seqs: std::ops::RangeInclusive<u64>) -> Vec<(u64, String, Vec<u8>)> {
        seqs.map(|s| (s, "XX_TEST".to_string(), build_ms3(SID, s as i32)))
            .collect()
    }

    async fn connect(path: &std::path::Path, backfill_port: Option<u16>) -> RecordStream {
        let cfg = RecordStreamConfig::new(
            StreamEndpoint::Shm {
                path: path.to_path_buf(),
                backfill: backfill_port
                    .map(|p| Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", p))),
            },
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec!["00_B_H_Z".into()],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        RecordStream::connect(cfg).await.unwrap()
    }

    async fn next(rs: &mut RecordStream) -> StreamRecord {
        tokio::time::timeout(Duration::from_secs(3), rs.next_record())
            .await
            .expect("client stalled: no record within 3s")
            .unwrap()
            .unwrap()
    }

    /// Slice 1: restarted writer continues payload numbering.
    #[tokio::test]
    async fn restart_with_continuous_sequence_delivers_in_order_without_backfill() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("restart.shm");
        let (port, conns, srv) = spawn_mock_seedlink_server(stored(1..=6), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        publish(&mut w1, 2);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);

        // Writer restarts; new ring already holds the next records when the reader notices.
        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        for seq in 3..=5 {
            publish(&mut w2, seq);
        }
        for expected in 3..=5 {
            let rec = next(&mut rs).await;
            assert_eq!(rec.envelope.sequence, expected);
            assert_eq!(rec.origin, StreamOrigin::Shm);
        }
        assert_eq!(rs.backfill_events(), 0);
        assert_eq!(conns.load(Ordering::SeqCst), 0);
        srv.abort();
    }

    /// Slice 1b: the reader notices the new ring before the new writer has published anything.
    #[tokio::test]
    async fn restart_with_empty_new_ring_and_continuous_sequence_does_not_backfill() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("restart_empty.shm");
        let (port, conns, srv) = spawn_mock_seedlink_server(stored(1..=6), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        publish(&mut w1, 2);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        // Reader polls the (empty) new ring first: nothing to deliver yet.
        let idle = tokio::time::timeout(Duration::from_millis(100), rs.next_record()).await;
        assert!(idle.is_err(), "no record expected from an empty new ring");
        for seq in 3..=4 {
            publish(&mut w2, seq);
        }
        for expected in 3..=4 {
            let rec = next(&mut rs).await;
            assert_eq!(rec.envelope.sequence, expected);
            assert_eq!(rec.origin, StreamOrigin::Shm);
        }
        assert_eq!(
            rs.backfill_events(),
            0,
            "continuous numbering needs no backfill"
        );
        assert_eq!(conns.load(Ordering::SeqCst), 0);
        srv.abort();
    }

    /// Slice 2a: records were lost during the restart; the client backfills them from SeedLink.
    #[tokio::test]
    async fn restart_with_sequence_jump_backfills_missing_records() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("jump.shm");
        let (port, conns, srv) = spawn_mock_seedlink_server(stored(1..=4), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        publish(&mut w1, 2);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);

        // 3 and 4 were never published to the new ring.
        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w2, 5);
        publish(&mut w2, 6);
        let mut got = Vec::new();
        for _ in 3..=6 {
            let rec = next(&mut rs).await;
            got.push((rec.envelope.sequence, rec.origin));
        }
        assert_eq!(
            got,
            vec![
                (3, StreamOrigin::Backfill),
                (4, StreamOrigin::Backfill),
                (5, StreamOrigin::Shm),
                (6, StreamOrigin::Shm)
            ]
        );
        assert_eq!(rs.backfill_events(), 1);
        assert_eq!(conns.load(Ordering::SeqCst), 1);
        srv.abort();
    }

    /// Slice 2b: same gap with an empty new ring at reattach time (gap seen on the first frame).
    #[tokio::test]
    async fn restart_with_empty_new_ring_then_sequence_jump_backfills() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("jump_empty.shm");
        let (port, _conns, srv) =
            spawn_mock_seedlink_server(stored(1..=6), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        publish(&mut w1, 2);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        let idle = tokio::time::timeout(Duration::from_millis(100), rs.next_record()).await;
        assert!(idle.is_err(), "no record expected from an empty new ring");
        publish(&mut w2, 5);
        let mut seqs = Vec::new();
        for _ in 3..=5 {
            seqs.push(next(&mut rs).await.envelope.sequence);
        }
        assert_eq!(seqs, vec![3, 4, 5]);
        assert_eq!(rs.backfill_events(), 1);
        srv.abort();
    }

    /// Slice 2c: gap but no backfill endpoint: log-and-continue, never stall.
    #[tokio::test]
    async fn restart_with_sequence_jump_without_backfill_endpoint_keeps_streaming() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("jump_nobackfill.shm");

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        let mut rs = connect(&path, None).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w2, 5);
        publish(&mut w2, 6);
        assert_eq!(next(&mut rs).await.envelope.sequence, 5);
        assert_eq!(next(&mut rs).await.envelope.sequence, 6);
        assert_eq!(rs.backfill_events(), 0);
    }

    /// Slice 3: a fresh writer process restarts payload numbering from a LOWER number (its
    /// persistent ringbuffer was lost). Sequence went backwards, so the old watermark is void:
    /// every new record must be delivered, not silently dropped as "already seen".
    #[tokio::test]
    async fn restart_with_lower_sequence_resets_watermark_and_delivers() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("lower.shm");
        let (port, conns, srv) = spawn_mock_seedlink_server(stored(1..=3), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 100);
        publish(&mut w1, 101);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 100);
        assert_eq!(next(&mut rs).await.envelope.sequence, 101);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        for seq in 1..=3 {
            publish(&mut w2, seq);
        }
        for expected in 1..=3 {
            let rec = next(&mut rs).await;
            assert_eq!(rec.envelope.sequence, expected);
            assert_eq!(rec.origin, StreamOrigin::Shm);
        }
        publish(&mut w2, 4);
        assert_eq!(next(&mut rs).await.envelope.sequence, 4);
        assert_eq!(rs.last_sequence(), Some(4));
        assert_eq!(rs.backfill_events(), 0);
        assert_eq!(conns.load(Ordering::SeqCst), 0);
        srv.abort();
    }

    /// Slice 3b: lower numbering, discovered while the new ring is still empty.
    #[tokio::test]
    async fn restart_with_empty_new_ring_then_lower_sequence_delivers() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("lower_empty.shm");

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 100);
        let mut rs = connect(&path, None).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 100);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        let idle = tokio::time::timeout(Duration::from_millis(100), rs.next_record()).await;
        assert!(idle.is_err());
        publish(&mut w2, 1);
        publish(&mut w2, 2);
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);
    }

    /// Slice 4: ring file removed while the writer is down; the client idles (no error, no
    /// spinning backfill) and resumes once the new ring appears.
    #[tokio::test]
    async fn ring_missing_for_a_while_then_returns_resumes() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("gone.shm");
        let (port, conns, srv) = spawn_mock_seedlink_server(stored(1..=6), None, false, None).await;

        let mut w1 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w1, 1);
        publish(&mut w1, 2);
        let mut rs = connect(&path, Some(port)).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);
        assert_eq!(next(&mut rs).await.envelope.sequence, 2);

        std::fs::remove_file(&path).unwrap();
        for _ in 0..3 {
            let idle = tokio::time::timeout(Duration::from_millis(100), rs.next_record()).await;
            assert!(idle.is_err(), "missing ring must idle, got {idle:?}");
        }
        assert_eq!(rs.backfill_events(), 0);
        assert_eq!(conns.load(Ordering::SeqCst), 0);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        publish(&mut w2, 3);
        publish(&mut w2, 4);
        assert_eq!(next(&mut rs).await.envelope.sequence, 3);
        assert_eq!(next(&mut rs).await.envelope.sequence, 4);
        assert_eq!(rs.backfill_events(), 0);
        srv.abort();
    }

    /// Slice 5: repeated restarts, each with a different ring geometry and an empty window.
    #[tokio::test]
    async fn repeated_restarts_with_changing_geometry_keep_streaming() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("multi.shm");

        let mut w = ShmRingWriter::create(&path, 4, 4352).unwrap();
        publish(&mut w, 1);
        let mut rs = connect(&path, None).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 1);

        let mut seq = 1;
        for slots in [8u32, 3, 16] {
            w = ShmRingWriter::create(&path, slots, 4352).unwrap();
            let idle = tokio::time::timeout(Duration::from_millis(60), rs.next_record()).await;
            assert!(idle.is_err());
            for _ in 0..2 {
                seq += 1;
                publish(&mut w, seq);
                assert_eq!(next(&mut rs).await.envelope.sequence, seq);
            }
        }
        assert_eq!(rs.last_sequence(), Some(seq));
    }

    /// Bug B2: writer A is replaced by writer B with a small ring and lower sequence numbers,
    /// and B overwrites the oldest slot right after reattach so the probe loop sees an
    /// `OverrunGap { missed >= 1 }` after the initial `OverrunGap { missed: 0 }`.
    /// The watermark must still reset and deliver B's lower-numbered records.
    #[tokio::test]
    async fn restart_with_lower_sequence_and_reattach_overrun_resets_watermark() {
        use std::sync::atomic::AtomicBool;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("lower_overrun.shm");

        // Use 16 slots on writer A so the reader configures overrun headroom (4 slots) and
        // retains it across reattach; writer B uses a smaller 8-slot ring.
        let mut w1 = ShmRingWriter::create(&path, 16, 4352).unwrap();
        publish(&mut w1, 10_000_000);
        publish(&mut w1, 10_000_001);
        let mut rs = connect(&path, None).await;
        assert_eq!(next(&mut rs).await.envelope.sequence, 10_000_000);
        assert_eq!(next(&mut rs).await.envelope.sequence, 10_000_001);

        let mut w2 = ShmRingWriter::create(&path, 8, 4352).unwrap();
        for seq in 1..=12u64 {
            publish(&mut w2, seq);
        }

        let base_ms3 = build_ms3(SID, 1);
        let stop = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let started_w = Arc::clone(&started);
        let writer_handle = std::thread::spawn(move || {
            let mut seq = 13u64;
            while !stop_w.load(Ordering::Relaxed) {
                let env = WaveformEnvelope::from_mseed_record(seq, base_ms3.clone()).unwrap();
                w2.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
                seq += 1;
                if seq == 20 {
                    started_w.store(true, Ordering::Release);
                }
            }
            w2
        });

        while !started.load(Ordering::Acquire) {
            std::thread::yield_now();
        }

        let rec = tokio::time::timeout(Duration::from_millis(500), rs.next_record()).await;
        stop.store(true, Ordering::Release);
        let mut w2 = writer_handle.join().unwrap();

        let rec = rec
            .expect("client stalled dropping lower-sequence records after reattach overrun")
            .unwrap()
            .unwrap();
        assert!(
            rec.envelope.sequence < 10_000_000,
            "expected lower-sequence record from writer B, got {}",
            rec.envelope.sequence
        );
        assert_eq!(rec.origin, StreamOrigin::Shm);

        let next_seq = w2.write_seq() + 1;
        publish(&mut w2, next_seq);
        let tail = next(&mut rs).await;
        assert!(tail.envelope.sequence < 10_000_000);
        assert!(rs.last_sequence().is_some_and(|s| s < 10_000_000));
    }
}
