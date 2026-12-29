use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use crust_config::{CrustRoot, init_root};
use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::PluginContext;
use crust_recordstream::{
    RecordStreamConfig, SeedLinkEndpoint, StateFile, StateFileFormat, StreamEndpoint,
    WaveformEnvelope,
};
use crust_slink_proto::StreamConfig;
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc};

use crustarc::archive::{ArchiveLayout, ArchiveTarget, OverlapFilterConfig};
use crustarc::cli::{CliMode, parse_args};
use crustarc::config::{
    ArchiverRunConfig, CrustArcTomlConfig, DEFAULT_RETENTION_DAYS, SyncMode, resolve_shm_path,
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

fn shared_shm_dir_set() -> bool {
    std::env::var_os("CRUSTCOMP_SHM_DIR").is_some_and(|v| !v.is_empty())
}

#[cfg(target_os = "linux")]
fn read_proc_io_write_bytes() -> u64 {
    let raw = fs::read_to_string("/proc/self/io").expect("read /proc/self/io");
    for line in raw.lines() {
        if let Some(val) = line.strip_prefix("write_bytes:") {
            return val.trim().parse::<u64>().expect("parse write_bytes");
        }
    }
    panic!("missing write_bytes in /proc/self/io");
}

fn setup_crust_root(dir: &TempDir) -> CrustRoot {
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();
    root
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn regression_periodic_sync_eliminates_state_interval_100_write_amplification() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    // A shared CRUSTCOMP_SHM_DIR holds other people's rings: this test stays out of it.
    if shared_shm_dir_set() {
        return;
    }
    let shm_dir = root.ensure_shm_dir().unwrap();
    let shm_path = shm_dir.join("io_amp_test.shm");
    let sds_dir = root.var_data_dir().join("sds_io_amp");
    let state_path = root.var_data_dir().join("crustarc/io_amp.state");

    // 120 stations x 11,141 x 512B records (~5.44 MiB raw miniSEED, matching tohoku-2011).
    let total_records: usize = 11_141;
    let n_channels: usize = 120;
    let mut writer = ShmRingWriter::create(&shm_path, 16_384, 1024).unwrap();
    for idx in 0..total_records {
        let sta = format!("S{:03}", idx % n_channels);
        let raw = build_ms2("XX", &sta, idx as i32, (idx % 60) as u8);
        let frame = WaveformEnvelope::from_mseed_record(idx as u64, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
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

    // Mirrors the benchmark configuration (`state_interval = 100`, `buffer_blocks = 100`) with SyncMode::Periodic.
    let cfg = ArchiverRunConfig {
        stream_config: sc,
        archives: vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        retention_days: DEFAULT_RETENTION_DAYS,
        buffer_blocks: 100,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: Some(state_path.clone()),
        state_format: StateFileFormat::V2,
        state_interval: 100,
        sync_mode: SyncMode::Periodic,
        sync_interval_secs: 10,
        idle_flush_secs: 1,
        verbose: 0,
        print_packets: 0,
        station_tags: BTreeMap::new(),
        default_tags: Vec::new(),
        local_seedcrust: None,
    };

    let io_before = read_proc_io_write_bytes();
    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Wait for idle_flush_secs=1 to flush + sync + checkpoint state_path after draining all 11,141 records.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && !state_path.exists() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        state_path.exists(),
        "expected idle_flush_secs=1 to sync and save state after draining"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = arch_task.await.unwrap().unwrap();
    let io_after = read_proc_io_write_bytes();
    let disk_write_bytes = io_after.saturating_sub(io_before);

    assert_eq!(summary.records_archived, total_records as u64);
    assert!(
        disk_write_bytes < 10 * 1024 * 1024,
        "expected < 10 MiB disk write_bytes for 5.44 MiB corpus with state_interval=100, got {} bytes ({:.2} MiB)",
        disk_write_bytes,
        disk_write_bytes as f64 / (1024.0 * 1024.0)
    );

    let (parsed, warnings) = StateFile::parse(&fs::read_to_string(&state_path).unwrap());
    assert!(warnings.is_empty());
    assert_eq!(parsed.entries.len(), n_channels + 1);

    let mut archived_bytes: u64 = 0;
    for ch in 0..n_channels {
        let p = sds_dir.join(format!(
            "2024/XX/S{ch:03}/BHZ.D/XX.S{ch:03}.00.BHZ.D.2024.167"
        ));
        archived_bytes += fs::metadata(&p).unwrap().len();
    }
    assert_eq!(archived_bytes, (total_records * 512) as u64);
    let _ = fs::remove_file(&shm_path);
    let _ = fs::remove_dir(&shm_dir);
}

#[tokio::test]
async fn regression_periodic_mode_preserves_strict_state_after_sync_ordering() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("ordering.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("ordering.state");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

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
        buffer_blocks: 100,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: Some(state_path.clone()),
        state_format: StateFileFormat::V2,
        state_interval: 2,
        sync_mode: SyncMode::Periodic,
        sync_interval_secs: 30,
        idle_flush_secs: 1,
        verbose: 0,
        print_packets: 0,
        station_tags: BTreeMap::new(),
        default_tags: Vec::new(),
        local_seedcrust: None,
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    for seq in 0..2u64 {
        let raw = build_ms2("XX", "ORD", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    // state_interval=2 under Periodic mode must flush RAM buffer -> OS page cache immediately
    // WITHOUT writing crustarc.state ahead of fdatasync.
    let sds_file = sds_dir.join("2024/XX/ORD/BHZ.D/XX.ORD.00.BHZ.D.2024.167");
    let deadline = tokio::time::Instant::now() + Duration::from_millis(800);
    while tokio::time::Instant::now() < deadline
        && !fs::metadata(&sds_file).is_ok_and(|m| m.len() == 1024)
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 1024);
    assert!(
        !state_path.exists(),
        "Periodic mode must NOT advance state_file ahead of fdatasync"
    );

    // Wait for idle_flush_secs=1 to sync dirty FD and then write state_file.
    let state_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < state_deadline && !state_path.exists() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        state_path.exists(),
        "expected idle_flush_secs=1 to sync and save state_file"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = arch_task.await.unwrap().unwrap();
    assert_eq!(summary.records_archived, 2);
}

#[tokio::test]
async fn regression_sync_mode_parsing_and_buffered_strict_modes() {
    assert_eq!(SyncMode::parse("periodic").unwrap(), SyncMode::Periodic);
    assert_eq!(SyncMode::parse("STRICT").unwrap(), SyncMode::Strict);
    assert_eq!(SyncMode::parse(" Buffered ").unwrap(), SyncMode::Buffered);
    assert!(SyncMode::parse("invalid").is_err());

    let def = CrustArcTomlConfig::default();
    assert_eq!(def.sync_mode, "periodic");
    assert!(def.shm_path.is_empty());

    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    let ctx_default = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_default = ArchiverRunConfig::from_plugin_context(&ctx_default).unwrap();
    assert_eq!(cfg_default.sync_mode, SyncMode::Periodic);

    fs::write(
        root.plugin_override_path("crustarc"),
        "sync_mode = \"strict\"\n",
    )
    .unwrap();
    let ctx_strict = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_strict = ArchiverRunConfig::from_plugin_context(&ctx_strict).unwrap();
    assert_eq!(cfg_strict.sync_mode, SyncMode::Strict);

    fs::write(
        root.plugin_override_path("crustarc"),
        "sync_mode = \"bogus\"\n",
    )
    .unwrap();
    let ctx_bad = PluginContext::load_with_root(root, "crustarc").unwrap();
    assert!(ArchiverRunConfig::from_plugin_context(&ctx_bad).is_err());

    let CliMode::Standalone(cli_cfg) =
        parse_args(["crustarc", "--sync-mode", "buffered", "127.0.0.1:18000"]).unwrap()
    else {
        panic!("expected standalone CLI mode");
    };
    assert_eq!(cli_cfg.sync_mode, SyncMode::Buffered);
    assert!(parse_args(["crustarc", "--sync-mode", "nope", "127.0.0.1:18000"]).is_err());

    // Strict mode saves state_file immediately on state_interval=2 even when timers are long.
    let strict_dir = TempDir::new().unwrap();
    let shm_strict = strict_dir.path().join("strict.shm");
    let sds_strict = strict_dir.path().join("sds_strict");
    let state_strict = strict_dir.path().join("strict.state");
    let mut w_strict = ShmRingWriter::create(&shm_strict, 8, 2048).unwrap();
    let mut sc_strict = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_strict,
            backfill: None,
        },
        vec![],
    );
    sc_strict.shm_poll_interval = Duration::from_millis(5);

    let (tx_s, rx_s) = mpsc::unbounded_channel();
    let sd_s = Arc::new(Notify::new());
    let task_s = tokio::spawn(run_archiver(
        ArchiverRunConfig {
            stream_config: sc_strict,
            archives: vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_strict.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            retention_days: DEFAULT_RETENTION_DAYS,
            buffer_blocks: 100,
            idle_timeout_secs: 300,
            max_open_files: None,
            queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
            overlap: OverlapFilterConfig::default(),
            state_file: Some(state_strict.clone()),
            state_format: StateFileFormat::V2,
            state_interval: 2,
            sync_mode: SyncMode::Strict,
            sync_interval_secs: 60,
            idle_flush_secs: 60,
            verbose: 0,
            print_packets: 0,
            station_tags: BTreeMap::new(),
            default_tags: Vec::new(),
            local_seedcrust: None,
        },
        Some(rx_s),
        Arc::clone(&sd_s),
    ));

    for seq in 0..2u64 {
        let raw = build_ms2("XX", "STR", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        w_strict.write_frame(&frame).unwrap();
    }
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < dl && !state_strict.exists() {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        state_strict.exists(),
        "Strict mode must flush, sync, and save state_file on state_interval=2"
    );
    let _ = tx_s.send(DaemonControlEvent::Shutdown);
    sd_s.notify_waiters();
    assert_eq!(task_s.await.unwrap().unwrap().records_archived, 2);

    // Buffered mode flushes buffers + saves state on state_interval without mid-stream sync storms,
    // and cleanly flushes + syncs on shutdown.
    let buf_dir = TempDir::new().unwrap();
    let shm_buf = buf_dir.path().join("buf.shm");
    let sds_buf = buf_dir.path().join("sds_buf");
    let state_buf = buf_dir.path().join("buf.state");
    let mut w_buf = ShmRingWriter::create(&shm_buf, 8, 2048).unwrap();
    let mut sc_buf = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_buf,
            backfill: None,
        },
        vec![],
    );
    sc_buf.shm_poll_interval = Duration::from_millis(5);
    let (tx_b, rx_b) = mpsc::unbounded_channel();
    let sd_b = Arc::new(Notify::new());
    let task_b = tokio::spawn(run_archiver(
        ArchiverRunConfig {
            stream_config: sc_buf,
            archives: vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_buf.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            retention_days: DEFAULT_RETENTION_DAYS,
            buffer_blocks: 100,
            idle_timeout_secs: 300,
            max_open_files: None,
            queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
            overlap: OverlapFilterConfig::default(),
            state_file: Some(state_buf.clone()),
            state_format: StateFileFormat::V2,
            state_interval: 2,
            sync_mode: SyncMode::Buffered,
            sync_interval_secs: 60,
            idle_flush_secs: 60,
            verbose: 0,
            print_packets: 0,
            station_tags: BTreeMap::new(),
            default_tags: Vec::new(),
            local_seedcrust: None,
        },
        Some(rx_b),
        Arc::clone(&sd_b),
    ));
    for seq in 0..3u64 {
        let raw = build_ms2("XX", "BUF", seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        w_buf.write_frame(&frame).unwrap();
    }
    let sds_buf_file = sds_buf.join("2024/XX/BUF/BHZ.D/XX.BUF.00.BHZ.D.2024.167");
    let dl_b = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < dl_b
        && (!state_buf.exists() || !fs::metadata(&sds_buf_file).is_ok_and(|m| m.len() >= 1024))
    {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(state_buf.exists());
    assert!(fs::metadata(&sds_buf_file).unwrap().len() >= 1024);

    let _ = tx_b.send(DaemonControlEvent::Shutdown);
    sd_b.notify_waiters();
    assert_eq!(task_b.await.unwrap().unwrap().records_archived, 3);
    assert_eq!(fs::metadata(&sds_buf_file).unwrap().len(), 3 * 512);
}

#[test]
fn regression_crustarc_default_shm_path_resolves_to_crust_root_shm_dir() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    let expected = root.shm_dir().join("seedcrust-waveforms.shm");

    let ctx = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();
    assert_eq!(
        cfg.stream_config.endpoint,
        StreamEndpoint::Auto {
            shm_path: expected.clone(),
            remote: SeedLinkEndpoint::plaintext("127.0.0.1", 18000),
        }
    );

    assert_eq!(resolve_shm_path(&root, "").unwrap(), expected);
    assert_eq!(
        resolve_shm_path(&root, "shm://custom.shm").unwrap(),
        root.shm_dir().join("custom.shm")
    );
    assert_eq!(
        resolve_shm_path(&root, "logical.shm").unwrap(),
        root.shm_dir().join("logical.shm")
    );

    // Logical URI in `source = "shm://custom.shm"` resolves against CrustRoot::shm_dir().
    fs::write(
        root.plugin_override_path("crustarc"),
        "source = \"shm://custom.shm\"\n",
    )
    .unwrap();
    let ctx_uri = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_uri = ArchiverRunConfig::from_plugin_context(&ctx_uri).unwrap();
    assert!(matches!(
        cfg_uri.stream_config.endpoint,
        StreamEndpoint::Shm { path, .. } if path == root.shm_dir().join("custom.shm")
    ));

    // Legacy var/run/seedcrust-waveforms.shm falls back to tmpfs ring when legacy is absent
    // and tmpfs ring exists, but honors legacy path if that file actually exists on disk.
    if shared_shm_dir_set() {
        return;
    }
    let tmpfs_dir = root.ensure_shm_dir().unwrap();
    let tmpfs_ring = tmpfs_dir.join("seedcrust-waveforms.shm");
    fs::write(&tmpfs_ring, b"tmpfs").unwrap();
    assert_eq!(
        resolve_shm_path(&root, "var/run/seedcrust-waveforms.shm").unwrap(),
        tmpfs_ring
    );

    let legacy_path = root.var_run_dir().join("seedcrust-waveforms.shm");
    fs::create_dir_all(legacy_path.parent().unwrap()).unwrap();
    fs::write(&legacy_path, b"legacy").unwrap();
    assert_eq!(
        resolve_shm_path(&root, "var/run/seedcrust-waveforms.shm").unwrap(),
        legacy_path
    );
    let _ = fs::remove_file(&tmpfs_ring);
    let _ = fs::remove_dir(&tmpfs_dir);
}
