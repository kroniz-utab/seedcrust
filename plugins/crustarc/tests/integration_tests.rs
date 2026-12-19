use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use crust_config::{CrustRoot, init_root};
use crust_inventory::sync_inventory;
use crust_ipc::{ShmRingWriter, TOPIC_WAVEFORM};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::{
    ControlRequest, PluginContext, PluginHooks, PluginRuntime, ScopeFilter, send_control_request,
};
use crust_recordstream::{
    RecordStreamConfig, SeedLinkEndpoint, StateFile, StateFileFormat, StreamEndpoint,
    WaveformEnvelope,
};
use crust_slink_proto::{
    HelloResponse, ProtocolVersion, ServerAction, ServerSession, StreamConfig, V3Frame, V4Frame,
    v3_wire_seq,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio_rustls::TlsAcceptor;

use crustarc::archive::{ArchiveLayout, ArchiveTarget, OverlapFilterConfig};
use crustarc::config::{
    ArchiverRunConfig, DEFAULT_PURGE_INTERVAL_SECS, DEFAULT_RETENTION_DAYS, SyncMode,
};
use crustarc::stream::{DaemonControlEvent, run_archiver};

fn build_ms2(net: &str, sta: &str, seq_tag: i32, hour: u8, min: u8, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, hour, min, sec, 0).unwrap();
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

async fn spawn_mock_seedlink_server(
    stored: Vec<(u64, String, Vec<u8>)>,
    tls_acceptor: Option<TlsAcceptor>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let handle = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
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

                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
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
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "CrustTest".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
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
                                        let bytes = match session.protocol {
                                            ProtocolVersion::V3_1 => V3Frame::Data {
                                                seq: v3_wire_seq(*seq),
                                                payload: raw.clone(),
                                            }
                                            .encode()
                                            .unwrap(),
                                            ProtocolVersion::V4_0 => {
                                                V4Frame::mseed_data(2, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap()
                                            }
                                        };
                                        if io.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    if fetch_only {
                                        let _ = io.write_all(b"END").await;
                                    }
                                }
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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

    (port, handle)
}

#[tokio::test]
async fn legacy_statefile_migration_and_flush_before_rename_durability() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("crustarc.state");

    // Pre-seed legacy state file at sequence 2 so only seq 3 & 4 should be fetched & archived.
    fs::write(&state_path, "XX      TEST    2 2024,06,15,00,00,01\n").unwrap();

    let records: Vec<(u64, String, Vec<u8>)> = (1..=4u64)
        .map(|seq| {
            (
                seq,
                "XX_TEST".to_string(),
                build_ms2("XX", "TEST", seq as i32, 0, 0, seq as u8),
            )
        })
        .collect();

    let (port, server) = spawn_mock_seedlink_server(records.clone(), None).await;

    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    sc.dialup = true;

    // Large write buffer (-B 100 = 51,200 bytes) + state_interval = 2 packets:
    // proves flush-before-rename durability flushes RAM buffers before writing .tmp -> fsync -> rename!
    let cfg = ArchiverRunConfig {
        stream_config: sc,
        archives: vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        retention_days: DEFAULT_RETENTION_DAYS,
        purge_interval_secs: DEFAULT_PURGE_INTERVAL_SECS,
        buffer_blocks: 100,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: Some(state_path.clone()),
        state_format: StateFileFormat::V2,
        state_interval: 2,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 10,
        idle_flush_secs: 2,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let summary = run_archiver(cfg, None, Arc::new(Notify::new()))
        .await
        .unwrap();
    assert_eq!(summary.records_received, 2);
    assert_eq!(summary.records_archived, 2);

    // State file migrated to #V2 at seq 4, with no leftover .tmp
    assert!(!dir.path().join("crustarc.state.tmp").exists());
    let state_raw = fs::read_to_string(&state_path).unwrap();
    assert!(state_raw.starts_with("#V2 "));
    let (parsed, warnings) = StateFile::parse(&state_raw);
    assert!(warnings.is_empty());
    assert_eq!(parsed.entries[0].station_id, "XX_TEST");
    assert_eq!(parsed.entries[0].sequence, Some(4));

    // Only seq 3 & 4 were written to SDS archive
    let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
    let archived = fs::read(sds_file).unwrap();
    assert_eq!(archived.len(), 1024);
    assert_eq!(&archived[..512], records[2].2.as_slice());
    assert_eq!(&archived[512..], records[3].2.as_slice());

    server.abort();
}

#[tokio::test]
async fn shm_overrun_gap_triggers_seedlink_backfill_into_sds_archive() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("waveforms.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("shm.state");

    let mut stored = Vec::new();
    for seq in 0..10u64 {
        stored.push((
            seq,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", seq as i32, 1, 0, seq as u8),
        ));
    }
    let (port, server) = spawn_mock_seedlink_server(stored.clone(), None).await;

    let mut writer = ShmRingWriter::create(&shm_path, 4, 2048).unwrap();
    let mut backfill_ep = SeedLinkEndpoint::plaintext("127.0.0.1", port);
    backfill_ep.protocol = crust_recordstream::ProtocolPreference::PinV4;

    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(backfill_ep)),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    sc.shm_poll_interval = Duration::from_millis(5);

    // Pre-write packets 0 and 1, let archiver read them, then overrun ring with 2..10
    for (seq, _, raw) in stored.iter().take(2) {
        let frame = WaveformEnvelope::from_mseed_record(*seq, raw.clone())
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        assert_eq!(frame.topic_id, TOPIC_WAVEFORM);
        writer.write_frame(&frame).unwrap();
    }

    let cfg = ArchiverRunConfig {
        stream_config: sc,
        archives: vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        retention_days: DEFAULT_RETENTION_DAYS,
        purge_interval_secs: DEFAULT_PURGE_INTERVAL_SECS,
        buffer_blocks: 16,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: Some(state_path.clone()),
        state_format: StateFileFormat::V2,
        state_interval: 5,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 10,
        idle_flush_secs: 2,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Wait briefly so archiver consumes 0 and 1 from SHM
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Overrun the 4-slot SHM ring with sequences 2..10
    for (seq, _, raw) in stored.iter().skip(2) {
        let frame = WaveformEnvelope::from_mseed_record(*seq, raw.clone())
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    // Wait until state file or archive shows all 10 records recovered via Backfill + Shm
    let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 10 * 512) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = tx.send(DaemonControlEvent::Shutdown);
    let summary = arch_task.await.unwrap().unwrap();
    assert!(summary.backfill_events >= 1);
    assert_eq!(summary.records_archived, 10);

    let archived = fs::read(&sds_file).unwrap();
    assert_eq!(archived.len(), 10 * 512);
    for (idx, (_, _, expected)) in stored.iter().enumerate() {
        assert_eq!(&archived[idx * 512..(idx + 1) * 512], expected.as_slice());
    }

    server.abort();
}

#[tokio::test]
async fn standalone_cli_smoke_slink_and_slinks_without_local_seedcrust() {
    let dir = TempDir::new().unwrap();
    let bin = env!("CARGO_BIN_EXE_crustarc");

    let stored = vec![
        (
            1u64,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", 10, 2, 0, 0),
        ),
        (
            2u64,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", 20, 2, 0, 1),
        ),
    ];

    // 1. Plaintext slink:// smoke test
    let (plain_port, plain_server) = spawn_mock_seedlink_server(stored.clone(), None).await;
    let plain_sds = dir.path().join("plain_sds");
    let plain_state = dir.path().join("plain.state");

    let output = tokio::task::spawn_blocking({
        let plain_sds = plain_sds.clone();
        let plain_state = plain_state.clone();
        move || {
            Command::new(bin)
                .args([
                    "-d",
                    "-SDS",
                    plain_sds.to_str().unwrap(),
                    "-x",
                    plain_state.to_str().unwrap(),
                    "-S",
                    "XX_TEST",
                    &format!("slink://127.0.0.1:{plain_port}"),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "slink:// CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        fs::read(plain_sds.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167"))
            .unwrap()
            .len(),
        1024
    );
    assert!(plain_state.exists());
    plain_server.abort();

    // 2. TLS slinks:// smoke test with custom CA
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));
    let tls_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key_der)
    .unwrap();
    let tls_acceptor = TlsAcceptor::from(Arc::new(tls_cfg));
    let (tls_port, tls_server) = spawn_mock_seedlink_server(stored, Some(tls_acceptor)).await;

    let ca_path = dir.path().join("ca.pem");
    fs::write(&ca_path, cert_pem).unwrap();
    let tls_sds = dir.path().join("tls_sds");
    let tls_state = dir.path().join("tls.state");

    let tls_out = tokio::task::spawn_blocking({
        let tls_sds = tls_sds.clone();
        let tls_state = tls_state.clone();
        let ca_path = ca_path.clone();
        move || {
            Command::new(bin)
                .args([
                    "-d",
                    "-SDS",
                    tls_sds.to_str().unwrap(),
                    "-x",
                    tls_state.to_str().unwrap(),
                    "--tls-ca",
                    ca_path.to_str().unwrap(),
                    "-S",
                    "XX_TEST",
                    &format!("slinks://localhost:{tls_port}"),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        tls_out.status.success(),
        "slinks:// CLI failed: {}",
        String::from_utf8_lossy(&tls_out.stderr)
    );
    assert_eq!(
        fs::read(tls_sds.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167"))
            .unwrap()
            .len(),
        1024
    );
    tls_server.abort();
}

#[tokio::test]
async fn crustcomp_daemon_hooks_filter_stations_reload_and_shutdown() {
    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();

    // Write inventory with two stations (XX.KEEP tagged "archive", YY.DROP untagged)
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.1">
  <Source>TEST</Source>
  <Created>2026-01-01T00:00:00Z</Created>
  <Network code="XX">
    <Station code="KEEP"><Latitude>1.0</Latitude><Longitude>2.0</Longitude><Elevation>10.0</Elevation></Station>
  </Network>
  <Network code="YY">
    <Station code="DROP"><Latitude>3.0</Latitude><Longitude>4.0</Longitude><Elevation>20.0</Elevation></Station>
  </Network>
</FDSNStationXML>"#;
    fs::write(root.inventory_dir().join("stations.xml"), xml).unwrap();
    fs::write(
        root.stations_dir().join("XX_KEEP.toml"),
        "tags = [\"archive\"]\n",
    )
    .unwrap();
    sync_inventory(&root).unwrap();

    let shm_path = root.var_run_dir().join("waveforms.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 8, 2048).unwrap();
    let sds_dir = root.var_data_dir().join("sds_daemon");

    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();
    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"shm\"\nshm_path = \"{}\"\n[[archives]]\nlayout = \"sds\"\npath = \"{}\"\n",
            shm_path.display(),
            sds_dir.display()
        ),
    )
    .unwrap();

    let ctx = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let sock_path = ctx.socket_path();
    let initial_cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();

    struct BridgeHooks {
        tx: mpsc::UnboundedSender<DaemonControlEvent>,
        shutdown: Arc<Notify>,
    }
    impl PluginHooks for BridgeHooks {
        fn on_reload(&mut self, ctx: &PluginContext) -> Result<(), String> {
            let cfg = ArchiverRunConfig::from_plugin_context(ctx).map_err(|e| e.to_string())?;
            self.tx
                .send(DaemonControlEvent::Reload(Box::new(cfg)))
                .map_err(|_| "stopped".to_string())
        }
        fn on_assign_stations(
            &mut self,
            generation: u64,
            stations: &[String],
        ) -> Result<(), String> {
            self.tx
                .send(DaemonControlEvent::AssignStations {
                    generation,
                    stations: stations.to_vec(),
                })
                .map_err(|_| "stopped".to_string())
        }
        fn on_scope_filter(&mut self, rules: &[String]) -> Result<(), String> {
            let _ = ScopeFilter::parse_rules(rules)?;
            self.tx
                .send(DaemonControlEvent::SetScope(rules.to_vec()))
                .map_err(|_| "stopped".to_string())
        }
        fn on_shutdown(&mut self) {
            let _ = self.tx.send(DaemonControlEvent::Shutdown);
            self.shutdown.notify_waiters();
        }
    }

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let mut runtime = PluginRuntime::with_hooks(
        ctx,
        Box::new(BridgeHooks {
            tx,
            shutdown: Arc::clone(&shutdown),
        }),
    )
    .unwrap();
    runtime.bind().unwrap();

    let rt_thread = std::thread::spawn(move || {
        while runtime.step_once().unwrap() {
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    let arch_task = tokio::spawn(run_archiver(initial_cfg, Some(rx), Arc::clone(&shutdown)));

    // Apply Scope ("tag:archive") & AssignStations via CrustComP UDS control RPC
    let scope_resp = send_control_request(
        &sock_path,
        "test",
        &ControlRequest::SetScope {
            rules: vec!["tag:archive".into()],
        },
    )
    .unwrap();
    assert!(scope_resp.ok);
    assert_eq!(scope_resp.visible_stations, vec!["XX.KEEP"]);

    let assign_resp = send_control_request(
        &sock_path,
        "test",
        &ControlRequest::AssignStations {
            generation: 1,
            stations: vec!["XX.KEEP".into()],
        },
    )
    .unwrap();
    assert!(assign_resp.ok);

    // Give archiver loop a moment to apply control events before writing SHM frames
    tokio::time::sleep(Duration::from_millis(40)).await;

    let keep_rec = build_ms2("XX", "KEEP", 1, 3, 0, 0);
    let drop_rec = build_ms2("YY", "DROP", 2, 3, 0, 1);
    // DROP goes first: the ring is ordered, so once KEEP's file exists both records were received.
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(0, drop_rec)
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();
    writer
        .write_frame(
            &WaveformEnvelope::from_mseed_record(1, keep_rec)
                .unwrap()
                .to_ipc_frame()
                .unwrap(),
        )
        .unwrap();

    let keep_path = sds_dir.join("2024/XX/KEEP/BHZ.D/XX.KEEP.00.BHZ.D.2024.167");
    let drop_path = sds_dir.join("2024/YY/DROP/BHZ.D/YY.DROP.00.BHZ.D.2024.167");

    // Not a fixed sleep: under disk contention the archiver can take longer than any guess, and a
    // Shutdown sent before it read the records ends the run with none received.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !keep_path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "records not archived in time"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let reload_resp = send_control_request(&sock_path, "test", &ControlRequest::Reload).unwrap();
    assert!(reload_resp.ok);

    tokio::time::sleep(Duration::from_millis(80)).await;
    let shutdown_resp =
        send_control_request(&sock_path, "test", &ControlRequest::Shutdown).unwrap();
    assert!(shutdown_resp.ok);

    rt_thread.join().unwrap();
    let summary = arch_task.await.unwrap().unwrap();
    assert_eq!(summary.records_received, 2);
    assert_eq!(summary.records_archived, 1);
    assert!(keep_path.exists());
    assert!(!drop_path.exists());
}
