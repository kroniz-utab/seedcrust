use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, init_root};
use crust_ipc::{FLAG_NONE, Frame, ShmRingWriter, TOPIC_WAVEFORM};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, parse_header};
use crust_plugin_sdk::PluginContext;
use crust_recordstream::{
    RecordStreamConfig, StateFile, StateFileFormat, StreamEndpoint, WaveformEnvelope,
};
use crust_slink_proto::StreamConfig;
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc};

use crustarc::archive::{
    ArchiveDataStream, ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig, PacketType,
};
use crustarc::cli::{CliMode, parse_args};
use crustarc::config::{
    ArchiverRunConfig, CrustArcTomlConfig, DEFAULT_IDLE_FLUSH_SECS, DEFAULT_PURGE_INTERVAL_SECS,
    DEFAULT_RETENTION_DAYS, DEFAULT_STATE_INTERVAL, DEFAULT_SYNC_INTERVAL_SECS, SyncMode,
};
use crustarc::stream::{DaemonControlEvent, run_archiver};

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

#[cfg(target_os = "linux")]
fn process_holds_path_open(target: &Path) -> bool {
    let Ok(canon) = fs::canonicalize(target) else {
        return false;
    };
    let Ok(entries) = fs::read_dir("/proc/self/fd") else {
        return false;
    };
    for entry in entries.flatten() {
        if let Ok(link) = fs::read_link(entry.path())
            && link == canon
        {
            return true;
        }
    }
    false
}

#[test]
fn regression_clean_fds_are_skipped_during_flush_all_sync() {
    let dir = TempDir::new().unwrap();
    let target = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: dir.path().to_string_lossy().into_owned(),
        retention_days: None,
    };
    let mut ds = ArchiveDataStream::new(target, 4096, 300, OverlapFilterConfig::default());
    let t0 = Instant::now();

    let r1 = build_ms2("XX", "STA1", 1, 1);
    let r2 = build_ms2("XX", "STA2", 2, 2);
    let r3 = build_ms2("XX", "STA3", 3, 3);
    let h1 = parse_header(&r1).unwrap();
    let h2 = parse_header(&r2).unwrap();
    let h3 = parse_header(&r3).unwrap();

    // Buffer 1 record in each of 3 streams -> no bytes written to kernel yet, so dirty_fd_count == 0.
    ds.write_record_at(&r1, &h1, PacketType::Data, t0).unwrap();
    ds.write_record_at(&r2, &h2, PacketType::Data, t0).unwrap();
    ds.write_record_at(&r3, &h3, PacketType::Data, t0).unwrap();
    assert_eq!(ds.dirty_fd_count(), 0);
    assert!(ds.has_pending_data());

    // First flush_all(true) writes all 3 buffers and syncs all 3 dirty FDs.
    ds.flush_all(true, t0).unwrap();
    assert_eq!(ds.last_sync_count(), 3);
    assert_eq!(ds.total_sync_calls(), 3);
    assert_eq!(ds.dirty_fd_count(), 0);
    assert!(!ds.has_pending_data());

    // Repeating flush_all(true) with no new writes MUST skip all 3 clean FDs.
    ds.flush_all(true, t0).unwrap();
    assert_eq!(ds.last_sync_count(), 0);
    assert_eq!(ds.total_sync_calls(), 3);
    assert_eq!(ds.dirty_fd_count(), 0);

    // Write 1 new record to STA2 only -> flush_all(true) must sync ONLY STA2 (1 FD).
    let r2_next = build_ms2("XX", "STA2", 4, 4);
    let h2_next = parse_header(&r2_next).unwrap();
    ds.write_record_at(&r2_next, &h2_next, PacketType::Data, t0)
        .unwrap();
    ds.flush_all(true, t0).unwrap();
    assert_eq!(ds.last_sync_count(), 1);
    assert_eq!(ds.total_sync_calls(), 4);
    assert_eq!(ds.dirty_fd_count(), 0);

    // Direct write (buffer_capacity = 0) marks FD dirty immediately; flush_all(false) keeps it dirty.
    let direct_dir = TempDir::new().unwrap();
    let mut set = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: direct_dir.path().to_string_lossy().into_owned(),
            retention_days: None,
        }],
        0,
        300,
        OverlapFilterConfig::default(),
    );
    assert!(set.archive_record(&r1).unwrap());
    assert_eq!(set.dirty_fd_count(), 1);
    set.flush_all(false).unwrap();
    assert_eq!(set.last_sync_count(), 0);
    assert_eq!(set.dirty_fd_count(), 1);
    set.flush_all(true).unwrap();
    assert_eq!(set.last_sync_count(), 1);
    assert_eq!(set.dirty_fd_count(), 0);
    set.flush_all(true).unwrap();
    assert_eq!(set.last_sync_count(), 0);
    assert_eq!(set.total_sync_calls(), 1);
}

#[test]
fn regression_two_phase_flush_writes_all_buffers_before_any_sync() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let bud_dir = dir.path().join("bud");

    let r1 = build_ms2("XX", "P1", 1, 1);
    let r2 = build_ms2("XX", "P2", 2, 2);
    let r3 = build_ms2("XX", "P3", 3, 3);

    // Multi-target ArchiveSet (SDS + BUD) with 6 buffered files across 2 targets.
    let mut set = ArchiveSet::new(
        vec![
            ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
            ArchiveTarget {
                layout: ArchiveLayout::Bud,
                path: bud_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
        ],
        10,
        300,
        OverlapFilterConfig::default(),
    );

    assert!(set.archive_record(&r1).unwrap());
    assert!(set.archive_record(&r2).unwrap());
    assert!(set.archive_record(&r3).unwrap());

    let expected_paths = vec![
        sds_dir.join("2024/XX/P1/BHZ.D/XX.P1.00.BHZ.D.2024.167"),
        sds_dir.join("2024/XX/P2/BHZ.D/XX.P2.00.BHZ.D.2024.167"),
        sds_dir.join("2024/XX/P3/BHZ.D/XX.P3.00.BHZ.D.2024.167"),
        bud_dir.join("XX/P1/P1.XX.00.BHZ.2024.167"),
        bud_dir.join("XX/P2/P2.XX.00.BHZ.2024.167"),
        bud_dir.join("XX/P3/P3.XX.00.BHZ.2024.167"),
    ];

    // Before flush_all, every file is still buffered in RAM (0 bytes on disk).
    for path in &expected_paths {
        assert_eq!(fs::metadata(path).unwrap().len(), 0);
    }

    let synced_paths = Mutex::new(HashSet::<PathBuf>::new());
    set.flush_all_with_sync_hook(true, |synced_path| {
        // On EVERY sync_data() call (including the very first!), Phase 1 must have already
        // written all 6 buffers to disk across both archive targets.
        for path in &expected_paths {
            assert_eq!(
                fs::metadata(path).unwrap().len(),
                512,
                "expected Phase 1 to write {} before syncing {}",
                path.display(),
                synced_path.display()
            );
        }
        synced_paths
            .lock()
            .unwrap()
            .insert(synced_path.to_path_buf());
    })
    .unwrap();

    assert_eq!(synced_paths.lock().unwrap().len(), 6);
    assert_eq!(set.last_sync_count(), 6);
    assert_eq!(set.dirty_fd_count(), 0);
}

#[test]
fn regression_default_state_interval_is_2000_and_overrides_respected() {
    assert_eq!(DEFAULT_STATE_INTERVAL, 2000);
    assert_eq!(DEFAULT_SYNC_INTERVAL_SECS, 10);
    assert_eq!(DEFAULT_IDLE_FLUSH_SECS, 2);

    let def = CrustArcTomlConfig::default();
    assert_eq!(def.state_interval, 2000);
    assert_eq!(def.sync_interval_secs, 10);
    assert_eq!(def.idle_flush_secs, 2);

    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();

    let ctx_default = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_default = ArchiverRunConfig::from_plugin_context(&ctx_default).unwrap();
    assert_eq!(cfg_default.state_interval, 2000);
    assert_eq!(cfg_default.sync_interval_secs, 10);
    assert_eq!(cfg_default.idle_flush_secs, 2);

    // Explicit TOML override (matching supervisor_e2e.rs state_interval = 1) must be honored verbatim.
    fs::write(
        root.plugin_override_path("crustarc"),
        "state_interval = 1\nsync_interval_secs = 5\nidle_flush_secs = 0\n",
    )
    .unwrap();
    let ctx_override = PluginContext::load_with_root(root, "crustarc").unwrap();
    let cfg_override = ArchiverRunConfig::from_plugin_context(&ctx_override).unwrap();
    assert_eq!(cfg_override.state_interval, 1);
    assert_eq!(cfg_override.sync_interval_secs, 5);
    assert_eq!(cfg_override.idle_flush_secs, 0);

    // Explicit CLI -x file:1 override must be honored verbatim.
    let mode = parse_args(["crustarc", "-x", "/tmp/test.state:1", "127.0.0.1:18000"]).unwrap();
    let CliMode::Standalone(cli_cfg) = mode else {
        panic!("expected standalone CLI mode");
    };
    assert_eq!(cli_cfg.state_interval, 1);
    assert_eq!(cli_cfg.sync_interval_secs, 10);
    assert_eq!(cli_cfg.idle_flush_secs, 2);
}

#[tokio::test]
async fn regression_wall_clock_idle_flush_flushes_tail_and_saves_state() {
    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();

    let shm_path = root.var_run_dir().join("idle_flush.shm");
    let sds_dir = root.var_data_dir().join("sds_idle_flush");
    let state_path = root.var_data_dir().join("crustarc/idle_flush.state");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"shm\"\nshm_path = \"{}\"\nstate_file = \"{}\"\nstate_interval = 2000\nsync_interval_secs = 0\nidle_flush_secs = 1\nbuffer_blocks = 100\n[[archives]]\nlayout = \"sds\"\npath = \"{}\"\n",
            shm_path.display(),
            state_path.display(),
            sds_dir.display()
        ),
    )
    .unwrap();

    let ctx = PluginContext::load_with_root(root, "crustarc").unwrap();
    let mut cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();
    cfg.stream_config.shm_poll_interval = Duration::from_millis(5);

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Send 3 tail packets (far below buffer_blocks=100 and state_interval=2000), then go quiet.
    for seq in 0..3u64 {
        let raw = build_ms2("XX", "TAIL", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    let sds_file = sds_dir.join("2024/XX/TAIL/BHZ.D/XX.TAIL.00.BHZ.D.2024.167");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut flushed_while_running = false;
    while tokio::time::Instant::now() < deadline {
        let data_ok = fs::metadata(&sds_file).is_ok_and(|m| m.len() == 3 * 512);
        let state_ok = state_path.exists();
        if data_ok && state_ok {
            flushed_while_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = arch_task.await.unwrap().unwrap();
    assert_eq!(summary.records_archived, 3);
    assert!(
        flushed_while_running,
        "expected wall-clock idle flush to flush 3 tail packets and save state before shutdown"
    );

    let (parsed, warnings) = StateFile::parse(&fs::read_to_string(&state_path).unwrap());
    assert!(warnings.is_empty());
    let tail_entry = parsed
        .entries
        .iter()
        .find(|e| e.station_id == "XX_TAIL")
        .expect("expected XX_TAIL entry in state file");
    assert_eq!(tail_entry.sequence, Some(2));
}

#[tokio::test]
async fn regression_wall_clock_sync_interval_bounds_durability_under_trickle() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("trickle.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("trickle.state");
    let mut writer = ShmRingWriter::create(&shm_path, 32, 2048).unwrap();

    let mut sc = RecordStreamConfig::new(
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
    );
    sc.shm_poll_interval = Duration::from_millis(5);

    // idle_flush_secs = 10 will NOT fire while packets trickle every 300ms,
    // and state_interval = 2000 will NOT fire; sync_interval_secs = 1 must flush & checkpoint!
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
        state_interval: 2000,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 1,
        idle_flush_secs: 10,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    let sds_file = sds_dir.join("2024/XX/TRKL/BHZ.D/XX.TRKL.00.BHZ.D.2024.167");
    let mut synced_mid_stream = false;
    let mut total_sent = 0u64;

    for seq in 0..8u64 {
        let raw = build_ms2("XX", "TRKL", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
        total_sent += 1;
        tokio::time::sleep(Duration::from_millis(300)).await;

        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 512) && state_path.exists() {
            synced_mid_stream = true;
            break;
        }
    }

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = arch_task.await.unwrap().unwrap();
    assert_eq!(summary.records_archived, total_sent);
    assert!(
        synced_mid_stream,
        "expected sync_interval_secs=1 to flush and save state during active low-rate trickle"
    );
}

#[test]
fn regression_archive_set_close_idle_at_evicts_and_flushes_dirty_fds() {
    let dir = TempDir::new().unwrap();
    let mut set = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: dir.path().to_string_lossy().into_owned(),
            retention_days: None,
        }],
        100,
        1,
        OverlapFilterConfig::default(),
    );

    let r1 = build_ms2("XX", "IDLE", 1, 1);
    assert!(set.archive_record(&r1).unwrap());
    assert_eq!(set.streams()[0].open_stream_count(), 1);

    let p1 = dir
        .path()
        .join("2024/XX/IDLE/BHZ.D/XX.IDLE.00.BHZ.D.2024.167");
    assert_eq!(fs::metadata(&p1).unwrap().len(), 0);

    // Advance virtual Instant past idle_timeout_secs=1 -> closes FD without 100 packets and flushes+syncs!
    let closed = set
        .close_idle_at(Instant::now() + Duration::from_secs(3))
        .unwrap();
    assert_eq!(closed, 1);
    assert_eq!(set.streams()[0].open_stream_count(), 0);
    assert_eq!(fs::metadata(&p1).unwrap().len(), 512);
    assert_eq!(set.total_sync_calls(), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn regression_wall_clock_close_idle_evicts_fds_without_100_packets() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("idle_evict.shm");
    let sds_dir = dir.path().join("sds");
    let mut writer = ShmRingWriter::create(&shm_path, 8, 2048).unwrap();

    let mut sc = RecordStreamConfig::new(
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
    );
    sc.shm_poll_interval = Duration::from_millis(5);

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
        idle_timeout_secs: 1,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: None,
        state_format: StateFileFormat::V2,
        state_interval: 2000,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 0,
        idle_flush_secs: 0,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Write only 1 packet (far below 100 packets) and let the FD sit idle past idle_timeout_secs=1.
    let raw = build_ms2("XX", "EVICT", 1, 1);
    let frame = WaveformEnvelope::from_mseed_record(0, raw)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&frame).unwrap();

    let sds_file = sds_dir.join("2024/XX/EVICT/BHZ.D/XX.EVICT.00.BHZ.D.2024.167");
    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < open_deadline && !sds_file.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sds_file.exists(), "expected archive file to be opened");

    let evict_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut evicted = false;
    while tokio::time::Instant::now() < evict_deadline {
        if !process_holds_path_open(&sds_file) {
            evicted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let _ = arch_task.await.unwrap().unwrap();

    assert!(
        evicted,
        "expected wall-clock close_idle_at to close idle FD without waiting for 100 more packets"
    );
    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 512);
}

#[tokio::test]
async fn regression_stream_error_exit_flushes_buffers_and_saves_state() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("err_exit.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("err_exit.state");
    let mut writer = ShmRingWriter::create(&shm_path, 8, 2048).unwrap();

    let mut sc = RecordStreamConfig::new(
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
    );
    sc.shm_poll_interval = Duration::from_millis(5);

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
        state_interval: 2000,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 0,
        idle_flush_secs: 0,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let arch_task = tokio::spawn(run_archiver(cfg, None, Arc::new(Notify::new())));

    for seq in 0..2u64 {
        let raw = build_ms2("XX", "ERRX", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    let sds_file = sds_dir.join("2024/XX/ERRX/BHZ.D/XX.ERRX.00.BHZ.D.2024.167");
    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < open_deadline && !sds_file.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sds_file.exists());
    // Give archiver time to buffer both records in RAM (still 0 bytes on disk)
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 0);
    assert!(!state_path.exists());

    // Trigger a stream.next_record() error via a malformed TOPIC_WAVEFORM frame
    let bad_frame = Frame {
        topic_id: TOPIC_WAVEFORM,
        flags: FLAG_NONE,
        payload: b"corrupt-envelope".to_vec(),
    };
    writer.write_frame(&bad_frame).unwrap();

    let res = arch_task.await.unwrap();
    assert!(
        res.is_err(),
        "expected run_archiver to return Err on corrupt frame"
    );
    assert_eq!(
        fs::metadata(&sds_file).unwrap().len(),
        1024,
        "expected buffered records to be flushed by archives.shutdown() on error exit"
    );
    assert!(
        state_path.exists(),
        "expected State File to be saved after archives.shutdown() on error exit"
    );
    let (parsed, warnings) = StateFile::parse(&fs::read_to_string(&state_path).unwrap());
    assert!(warnings.is_empty());
    let errx_entry = parsed
        .entries
        .iter()
        .find(|e| e.station_id == "XX_ERRX")
        .expect("expected XX_ERRX entry in state file");
    assert_eq!(errx_entry.sequence, Some(1));
}

#[tokio::test]
async fn regression_biased_shutdown_not_starved_by_continuous_packets() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("flood.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("flood.state");
    let mut writer = ShmRingWriter::create(&shm_path, 256, 2048).unwrap();

    let mut sc = RecordStreamConfig::new(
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
    );
    sc.shm_poll_interval = Duration::from_millis(1);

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
        state_interval: 2000,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 10,
        idle_flush_secs: 2,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };

    let stop_flood = Arc::new(AtomicBool::new(false));
    let stop_flood_bg = Arc::clone(&stop_flood);
    let flood_thread = std::thread::spawn(move || {
        let mut seq = 0u64;
        while !stop_flood_bg.load(Ordering::Relaxed) {
            let raw = build_ms2("XX", "FLOD", (seq % 1000) as i32, (seq % 60) as u8);
            let frame = WaveformEnvelope::from_mseed_record(seq, raw)
                .unwrap()
                .to_ipc_frame()
                .unwrap();
            let _ = writer.write_frame(&frame);
            seq += 1;
            if seq.is_multiple_of(32) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    });

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Let continuous flood run briefly, then trigger Shutdown while packets are continuously arriving.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();

    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("biased shutdown must not be starved by continuous incoming packets")
        .unwrap()
        .unwrap();

    stop_flood.store(true, Ordering::Relaxed);
    flood_thread.join().unwrap();

    assert!(summary.records_archived >= 1);
    let sds_file = sds_dir.join("2024/XX/FLOD/BHZ.D/XX.FLOD.00.BHZ.D.2024.167");
    assert_eq!(
        fs::metadata(&sds_file).unwrap().len(),
        summary.records_archived * 512
    );
    assert!(state_path.exists());
}
