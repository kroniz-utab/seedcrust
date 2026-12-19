//! Issue #147: a stop's archive sync must give up after a time budget instead of outliving the
//! Supervisor's stop grace; unsynced files stay dirty and the State File is not advanced.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crust_config::{CrustRoot, init_root};
use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    RecordStreamConfig, StateFile, StateFileFormat, StreamEndpoint, WaveformEnvelope,
};
use crust_slink_proto::StreamConfig;
use crustarc::archive::{ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig};
use crustarc::config::{
    ArchiverRunConfig, DEFAULT_PURGE_INTERVAL_SECS, DEFAULT_RETENTION_DAYS, SyncMode,
};
use crustarc::error::CrustArcError;
use crustarc::stream::run_archiver_with_stop_budget;
use tempfile::TempDir;
use tokio::sync::Notify;

fn build_ms2(sta: &str, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 0, 0, sec, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

// 512 files on 128 threads: four files per worker, so a worker out of budget skips its tail.
const FILES: usize = 512;
const SYNC_MS: u64 = 50;

fn dirty_set(dir: &TempDir, stopping: bool, budget: Duration) -> ArchiveSet {
    let mut set = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: dir.path().to_string_lossy().into_owned(),
            retention_days: None,
        }],
        10,
        300,
        OverlapFilterConfig::default(),
    )
    .with_stop_flag(Arc::new(AtomicBool::new(stopping)))
    .with_stop_budget(budget);
    for i in 0..FILES {
        assert!(
            set.archive_record(&build_ms2(&format!("S{i:03}"), 1))
                .unwrap()
        );
    }
    set
}

fn slow_sync(calls: &AtomicUsize) -> impl Fn(&Path) + Sync + '_ {
    move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(SYNC_MS));
    }
}

#[test]
fn stop_budget_leaves_unsynced_files_dirty() {
    let dir = TempDir::new().unwrap();
    let mut set = dirty_set(&dir, true, Duration::from_millis(100));
    let calls = AtomicUsize::new(0);

    let res = set.flush_all_with_sync_hook(true, slow_sync(&calls));

    let Err(CrustArcError::StopBudgetExceeded { unsynced }) = res else {
        panic!("want StopBudgetExceeded, got {res:?}");
    };
    assert!(unsynced > 0);
    assert_eq!(calls.load(Ordering::SeqCst), FILES - unsynced);
    assert_eq!(set.dirty_fd_count(), unsynced);
    assert!(!set.may_save_state_on_exit(true));
}

#[test]
fn reload_shutdown_has_no_deadline() {
    let dir = TempDir::new().unwrap();
    let mut set = dirty_set(&dir, false, Duration::ZERO);
    set.shutdown().unwrap();
    assert_eq!(set.dirty_fd_count(), 0);
}

#[test]
fn deadline_is_shared_between_checkpoint_and_shutdown() {
    let dir = TempDir::new().unwrap();
    let mut set = dirty_set(&dir, true, Duration::from_millis(100));
    let calls = AtomicUsize::new(0);
    assert!(
        set.flush_all_with_sync_hook(true, slow_sync(&calls))
            .is_err()
    );

    // shutdown() does not sleep per file: a fresh clock would let it finish within the budget.
    let res = set.shutdown();
    assert!(
        matches!(res, Err(CrustArcError::StopBudgetExceeded { .. })),
        "shutdown restarted the stop clock: {res:?}"
    );
}

fn run_config(
    dir: &TempDir,
) -> (
    ArchiverRunConfig,
    ShmRingWriter,
    std::path::PathBuf,
    std::path::PathBuf,
) {
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    let shm_path = root.var_run_dir().join("stop_budget.shm");
    let sds_dir = root.var_data_dir().join("sds_stop_budget");
    let state_path = root.var_data_dir().join("crustarc/stop_budget.state");
    fs::create_dir_all(state_path.parent().unwrap()).unwrap();
    let writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();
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
        // A checkpoint after every 3 packets; no wall-clock checkpoint within the test.
        state_interval: 3,
        sync_mode: SyncMode::default(),
        sync_interval_secs: 0,
        idle_flush_secs: 600,
        verbose: 0,
        print_packets: 0,
        station_tags: Default::default(),
        default_tags: Vec::new(),
    };
    (cfg, writer, state_path, sds_dir)
}

/// A stop that runs out of budget exits Ok and leaves the State File exactly as the last
/// checkpoint wrote it.
#[tokio::test]
async fn out_of_budget_stop_exits_ok_and_keeps_state_file_byte_identical() {
    let dir = TempDir::new().unwrap();
    let (cfg, mut writer, state_path, sds) = run_config(&dir);
    let shutdown = Arc::new(Notify::new());
    let stop = Arc::new(AtomicBool::new(false));
    let task = tokio::spawn(run_archiver_with_stop_budget(
        cfg,
        None,
        Arc::clone(&shutdown),
        Arc::clone(&stop),
        Duration::ZERO,
    ));

    let frame = |seq: u64| {
        WaveformEnvelope::from_mseed_record(seq, build_ms2("TEST", seq as u8))
            .unwrap()
            .to_ipc_frame()
            .unwrap()
    };
    for seq in 0..3 {
        writer.write_frame(&frame(seq)).unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let checkpointed = loop {
        let state = fs::read(&state_path).ok();
        if state.as_ref().is_some_and(|b| !b.is_empty()) {
            break state.unwrap();
        }
        assert!(tokio::time::Instant::now() < deadline, "no checkpoint");
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    // Two more records: archived and buffered, but below the checkpoint interval.
    for seq in 3..5 {
        writer.write_frame(&frame(seq)).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    shutdown.notify_one();

    let summary = task.await.unwrap().expect("an out-of-budget stop exits Ok");
    assert_eq!(summary.records_archived, 5);
    assert_eq!(fs::read(&state_path).unwrap(), checkpointed);
    let (parsed, _) = StateFile::parse(&String::from_utf8(checkpointed).unwrap());
    let entry = parsed.entries.iter().find(|e| e.station_id == "XX_TEST");
    assert_eq!(entry.and_then(|e| e.sequence), Some(2));
    // Out of budget skips the sync, never the write: all 5 records are in the archive.
    let record_len = build_ms2("TEST", 0).len() as u64;
    assert_eq!(dir_bytes(&sds), 5 * record_len);
}

fn dir_bytes(dir: &std::path::Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let path = e.unwrap().path();
            if path.is_dir() {
                dir_bytes(&path)
            } else {
                fs::metadata(&path).unwrap().len()
            }
        })
        .sum()
}
