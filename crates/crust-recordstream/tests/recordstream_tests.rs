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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_bg = Arc::clone(&conn_count);

    let handle = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let idx = conn_count_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let stored = stored.clone();
            let tls_acc = tls_acceptor.clone();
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
                                        let json = format!(
                                            "{{\"software\":\"mock/1.0\",\"organization\":\"Test\",\"item\":\"{level}\"}}"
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
