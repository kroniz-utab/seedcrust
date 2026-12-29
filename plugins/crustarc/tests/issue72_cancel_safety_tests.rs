use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    BackoffPolicy, RecordStreamConfig, SeedLinkEndpoint, StateFileFormat, StreamEndpoint,
    WaveformEnvelope,
};
use crust_slink_proto::{
    HelloResponse, ProtocolVersion, ServerAction, ServerSession, StreamConfig, V4Frame,
};
use crustarc::archive::{ArchiveLayout, ArchiveTarget, OverlapFilterConfig};
use crustarc::config::{ArchiverRunConfig, DEFAULT_RETENTION_DAYS, SyncMode};
use crustarc::stream::{DaemonControlEvent, run_archiver};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::time::Instant as TokioInstant;

fn build_ms2(net: &str, sta: &str, seq_tag: i32, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 0, 0, sec, 0).unwrap();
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

fn build_archiver_cfg(
    sc: RecordStreamConfig,
    sds_dir: &Path,
    state_file: Option<PathBuf>,
) -> ArchiverRunConfig {
    ArchiverRunConfig {
        stream_config: sc,
        archives: vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        retention_days: DEFAULT_RETENTION_DAYS,
        buffer_blocks: 0,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file,
        state_format: StateFileFormat::V2,
        state_interval: 0,
        sync_mode: SyncMode::Buffered,
        sync_interval_secs: 0,
        idle_flush_secs: 0,
        verbose: 0,
        print_packets: 0,
        station_tags: BTreeMap::new(),
        default_tags: Vec::new(),
        local_seedcrust: None,
    }
}

// The mocks number a connection when it sends HELLO, not on accept: local port scanners
// connect to new listeners and send `GET /`, which is not an archiver connection.

#[tokio::test]
async fn issue72_run_archiver_preserves_seedlink_backoff_across_maintenance_ticks() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");

    let r1 = build_ms2("XX", "TEST", 1, 1);
    let r2 = build_ms2("XX", "TEST", 2, 2);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let disconnect_at: Arc<Mutex<Option<TokioInstant>>> = Arc::new(Mutex::new(None));
    let reconnect_at: Arc<Mutex<Option<TokioInstant>>> = Arc::new(Mutex::new(None));
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let disconnect_bg = Arc::clone(&disconnect_at);
    let reconnect_bg = Arc::clone(&reconnect_at);
    let done_bg = Arc::clone(&test_done);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conns_bg = Arc::clone(&conns_bg);
            let r1 = r1.clone();
            let r2 = r2.clone();
            let disconnect_bg = Arc::clone(&disconnect_bg);
            let reconnect_bg = Arc::clone(&reconnect_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                let mut conn_idx = 0;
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
                                    conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                    if conn_idx == 2 {
                                        reconnect_bg
                                            .lock()
                                            .await
                                            .get_or_insert_with(TokioInstant::now);
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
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
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 1 {
                                        let pkt = V4Frame::mseed_data(2, 1, "XX_TEST", r1.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        let _ = tcp.write_all(&pkt).await;
                                        tokio::time::sleep(Duration::from_millis(50)).await;
                                        *disconnect_bg.lock().await = Some(TokioInstant::now());
                                        return;
                                    } else {
                                        let min_seq = session
                                            .slots
                                            .first()
                                            .and_then(|s| s.start_seq)
                                            .unwrap_or(0);
                                        if min_seq <= 2 {
                                            let pkt =
                                                V4Frame::mseed_data(2, 2, "XX_TEST", r2.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            if tcp.write_all(&pkt).await.is_err() {
                                                return;
                                            }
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
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    sc.io_timeout = Duration::from_secs(5);
    sc.backoff = BackoffPolicy {
        initial: Duration::from_millis(1600),
        max: Duration::from_millis(3200),
        multiplier: 2.0,
    };

    let cfg = build_archiver_cfg(sc, &sds_dir, None);
    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
    let wait_deadline = TokioInstant::now() + Duration::from_secs(6);
    while TokioInstant::now() < wait_deadline {
        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    test_done.store(true, Ordering::SeqCst);
    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver must shut down cleanly")
        .unwrap()
        .unwrap();
    srv.abort();

    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 1024);
    assert_eq!(summary.records_archived, 2);
    assert_eq!(conns.load(Ordering::SeqCst), 2);

    let disc = disconnect_at.lock().await.expect("disconnect_at recorded");
    let reconn = reconnect_at.lock().await.expect("reconnect_at recorded");
    let elapsed = reconn.saturating_duration_since(disc);
    assert!(
        elapsed >= Duration::from_millis(1350),
        "expected >=1350ms backoff preserved across 500ms maintenance ticks, reconnected in {}ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn issue72_run_archiver_completes_slow_multi_station_reconnect_handshake_over_500ms() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");

    let r1 = build_ms2("XX", "S00", 1, 1);
    let r2 = build_ms2("XX", "S00", 2, 2);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let aborted_handshakes = Arc::new(AtomicUsize::new(0));
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let aborted_bg = Arc::clone(&aborted_handshakes);
    let done_bg = Arc::clone(&test_done);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conns_bg = Arc::clone(&conns_bg);
            let r1 = r1.clone();
            let r2 = r2.clone();
            let aborted_bg = Arc::clone(&aborted_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                let mut conn_idx = 0;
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
                                    conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                    if conn_idx >= 2 {
                                        tokio::time::sleep(Duration::from_millis(40)).await;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (slow multi-sta mock)".into(),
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
                                        tokio::time::sleep(Duration::from_millis(40)).await;
                                    }
                                    let wire = match session.protocol {
                                        ProtocolVersion::V3_1 => rep.to_wire_v3(),
                                        ProtocolVersion::V4_0 => rep.to_wire_v4(),
                                    };
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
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
                                                V4Frame::mseed_data(2, 1, "XX_S00", r1.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                        }
                                        tokio::time::sleep(Duration::from_millis(50)).await;
                                        return;
                                    } else if min_seq <= 2 {
                                        let pkt = V4Frame::mseed_data(2, 2, "XX_S00", r2.clone())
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

    let streams: Vec<StreamConfig> = (0..10)
        .map(|i| StreamConfig {
            station_id: format!("XX_S{i:02}"),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        })
        .collect();

    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
        streams,
    );
    sc.io_timeout = Duration::from_secs(5);
    sc.backoff = BackoffPolicy {
        initial: Duration::from_millis(100),
        max: Duration::from_millis(500),
        multiplier: 2.0,
    };

    let cfg = build_archiver_cfg(sc, &sds_dir, None);
    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    let sds_file = sds_dir.join("2024/XX/S00/BHZ.D/XX.S00.00.BHZ.D.2024.167");
    let wait_deadline = TokioInstant::now() + Duration::from_secs(5);
    let mut seq2_archived = false;
    while TokioInstant::now() < wait_deadline {
        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024) {
            seq2_archived = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    test_done.store(true, Ordering::SeqCst);
    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver must shut down cleanly")
        .unwrap()
        .unwrap();
    srv.abort();

    assert!(
        seq2_archived,
        "seq 2 must archive after >500ms reconnect handshake (archived={})",
        summary.records_archived
    );
    assert_eq!(conns.load(Ordering::SeqCst), 2);
    assert_eq!(
        aborted_handshakes.load(Ordering::SeqCst),
        0,
        "maintenance_tick must not abort slow multi-station SeedLink handshake"
    );
}

#[tokio::test]
async fn issue72_run_archiver_triggers_io_timeout_on_stalled_seedlink_and_shm_backfill() {
    // Subcase A: stalled slink:// socket triggers io_timeout despite 500ms maintenance ticks.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds_slink");
        let r1 = build_ms2("XX", "TEST", 1, 1);
        let r2 = build_ms2("XX", "TEST", 2, 2);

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
                let conns_bg = Arc::clone(&conns_bg);
                let r1 = r1.clone();
                let r2 = r2.clone();
                let hold_bg = Arc::clone(&hold_bg);
                let done_bg = Arc::clone(&done_bg);

                tokio::spawn(async move {
                    let mut conn_idx = 0;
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
                                        conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (stalled mock)".into(),
                                            organization: "Test".into(),
                                            capabilities: vec!["SLPROTO:4.0".into()],
                                        };
                                        if tcp.write_all(hello.to_wire().as_bytes()).await.is_err()
                                        {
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
                                    ServerAction::StartTransfer { .. } => {
                                        if conn_idx == 1 {
                                            let pkt =
                                                V4Frame::mseed_data(2, 1, "XX_TEST", r1.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                            let _ = tcp.write_all(&pkt).await;
                                            while !done_bg.load(Ordering::SeqCst) {
                                                hold_bg.notified().await;
                                            }
                                            return;
                                        } else {
                                            let min_seq = session
                                                .slots
                                                .first()
                                                .and_then(|s| s.start_seq)
                                                .unwrap_or(0);
                                            if min_seq <= 2 {
                                                let pkt = V4Frame::mseed_data(
                                                    2,
                                                    2,
                                                    "XX_TEST",
                                                    r2.clone(),
                                                )
                                                .unwrap()
                                                .encode()
                                                .unwrap();
                                                if tcp.write_all(&pkt).await.is_err() {
                                                    return;
                                                }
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
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                });
            }
        });

        let mut sc = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", port)),
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec![],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        sc.io_timeout = Duration::from_millis(1200);
        sc.keepalive_interval = None;
        sc.backoff = BackoffPolicy {
            initial: Duration::from_millis(100),
            max: Duration::from_millis(200),
            multiplier: 2.0,
        };

        let cfg = build_archiver_cfg(sc, &sds_dir, None);
        let (tx, rx) = mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

        let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
        let wait_deadline = TokioInstant::now() + Duration::from_millis(4500);
        let mut recovered = false;
        while TokioInstant::now() < wait_deadline {
            if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024) {
                recovered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        test_done.store(true, Ordering::SeqCst);
        hold_notify.notify_waiters();
        let _ = tx.send(DaemonControlEvent::Shutdown);
        shutdown.notify_waiters();
        let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
            .await
            .expect("archiver must shut down cleanly")
            .unwrap()
            .unwrap();
        srv.abort();

        assert!(
            recovered,
            "stalled slink:// socket must trigger 1200ms io_timeout and reconnect despite 500ms ticks (archived={})",
            summary.records_archived
        );
        assert_eq!(summary.records_archived, 2);
        assert_eq!(conns.load(Ordering::SeqCst), 2);
    }

    // Subcase B: stalled shm:// SeedLink backfill socket triggers io_timeout despite 500ms ticks.
    {
        let dir = TempDir::new().unwrap();
        let shm_path = dir.path().join("stalled_backfill.shm");
        let sds_dir = dir.path().join("sds_shm");

        let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).unwrap();
        let mut all_records = Vec::new();
        for seq in 1..=10u64 {
            let raw = build_ms2("XX", "TEST", seq as i32, seq as u8);
            all_records.push((seq, "XX_TEST".to_string(), raw));
        }

        for (seq, _, raw) in &all_records[0..2] {
            let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
            writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conns = Arc::new(AtomicUsize::new(0));
        let hold_notify = Arc::new(Notify::new());
        let test_done = Arc::new(AtomicBool::new(false));

        let conns_bg = Arc::clone(&conns);
        let hold_bg = Arc::clone(&hold_notify);
        let done_bg = Arc::clone(&test_done);
        let stored = all_records.clone();

        let srv = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let conns_bg = Arc::clone(&conns_bg);
                let stored = stored.clone();
                let hold_bg = Arc::clone(&hold_bg);
                let done_bg = Arc::clone(&done_bg);

                tokio::spawn(async move {
                    let mut conn_idx = 0;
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
                                        conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                        let hello = HelloResponse {
                                            software: "SeedLink v4.0 (stalled backfill mock)"
                                                .into(),
                                            organization: "Test".into(),
                                            capabilities: vec!["SLPROTO:4.0".into()],
                                        };
                                        if tcp.write_all(hello.to_wire().as_bytes()).await.is_err()
                                        {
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
                                    ServerAction::StartTransfer { fetch_only } => {
                                        let min_seq = session
                                            .slots
                                            .first()
                                            .and_then(|s| s.start_seq)
                                            .unwrap_or(0);
                                        if conn_idx == 1 {
                                            for (seq, sta, raw) in &stored {
                                                if *seq == 3 && *seq >= min_seq {
                                                    let pkt = V4Frame::mseed_data(
                                                        2,
                                                        *seq,
                                                        sta,
                                                        raw.clone(),
                                                    )
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap();
                                                    let _ = tcp.write_all(&pkt).await;
                                                    break;
                                                }
                                            }
                                            while !done_bg.load(Ordering::SeqCst) {
                                                hold_bg.notified().await;
                                            }
                                            return;
                                        } else {
                                            for (seq, sta, raw) in &stored {
                                                if *seq < min_seq {
                                                    continue;
                                                }
                                                let pkt =
                                                    V4Frame::mseed_data(2, *seq, sta, raw.clone())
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
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                });
            }
        });

        let mut sc = RecordStreamConfig::new(
            StreamEndpoint::Shm {
                path: shm_path,
                backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
            },
            vec![StreamConfig {
                station_id: "XX_TEST".into(),
                selectors: vec![],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        sc.shm_poll_interval = Duration::from_millis(5);
        sc.io_timeout = Duration::from_millis(1200);
        sc.backoff = BackoffPolicy {
            initial: Duration::from_millis(100),
            max: Duration::from_millis(200),
            multiplier: 2.0,
        };

        let cfg = build_archiver_cfg(sc, &sds_dir, None);
        let (tx, rx) = mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

        let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
        let initial_dl = TokioInstant::now() + Duration::from_secs(2);
        while TokioInstant::now() < initial_dl
            && !fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fs::metadata(&sds_file).unwrap().len(), 1024);

        // Overrun the 4-slot ring with sequences 3..=10 (SHM retains only 7..=10).
        for (seq, _, raw) in &all_records[2..10] {
            let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
            writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
        }

        let backfill_dl = TokioInstant::now() + Duration::from_secs(5);
        let mut all_archived = false;
        while TokioInstant::now() < backfill_dl {
            if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 10 * 512) {
                all_archived = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        test_done.store(true, Ordering::SeqCst);
        hold_notify.notify_waiters();
        let _ = tx.send(DaemonControlEvent::Shutdown);
        shutdown.notify_waiters();
        let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
            .await
            .expect("archiver must shut down cleanly")
            .unwrap()
            .unwrap();
        srv.abort();

        assert!(
            all_archived,
            "stalled shm:// SeedLink backfill must trigger 1200ms io_timeout and recover 1..=10 despite 500ms ticks (archived={})",
            summary.records_archived
        );
        assert_eq!(fs::metadata(&sds_file).unwrap().len(), 10 * 512);
        assert_eq!(summary.records_archived, 10);
        assert_eq!(conns.load(Ordering::SeqCst), 2);
    }
}
