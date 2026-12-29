use std::collections::BTreeMap;
use std::fs::{self, FileTimes};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    RecordStreamConfig, StateFile, StateFileFormat, StreamEndpoint, WaveformEnvelope,
};
use crust_slink_proto::StreamConfig;
use crustarc::archive::{ArchiveLayout, ArchiveTarget, OverlapFilterConfig};
use crustarc::config::{ArchiverRunConfig, DEFAULT_RETENTION_DAYS, SyncMode};
use crustarc::retention::{epoch_day_to_yday, utc_today_yday, yday_to_epoch_day};
use crustarc::stream::{DaemonControlEvent, run_archiver};
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc};

fn days_ago_yday(days_ago: i64) -> (i32, u16) {
    let (ty, td) = utc_today_yday();
    let today_epoch = yday_to_epoch_day(ty, td).expect("valid UTC today");
    epoch_day_to_yday(today_epoch - days_ago)
}

fn build_ms2_yday(net: &str, sta: &str, yday_date: (i32, u16), seq_tag: i32, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_yday_hms_ns(yday_date.0, i32::from(yday_date.1), 12, 0, sec, 0).unwrap();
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

fn write_seed_file(base: &Path, rel: &str, bytes: &[u8]) -> PathBuf {
    let path = base.join(rel);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, bytes).unwrap();
    path
}

fn sds_rel(net: &str, sta: &str, date: (i32, u16)) -> String {
    format!(
        "{:04}/{net}/{sta}/BHZ.D/{net}.{sta}.00.BHZ.D.{:04}.{:03}",
        date.0, date.0, date.1
    )
}

fn bud_rel(net: &str, sta: &str, date: (i32, u16)) -> String {
    format!("{net}/{sta}/{sta}.{net}.00.BHZ.{:04}.{:03}", date.0, date.1)
}

fn dlog_rel(net: &str, sta: &str, date: (i32, u16)) -> String {
    format!(
        "{sta}/00.BHZ.D/{sta}.{net}.BHZ.D.{:04}.{:03}.1200",
        date.0, date.1
    )
}

fn build_shm_config(
    shm_path: &Path,
    archives: Vec<ArchiveTarget>,
    retention_days: u64,
    state_file: Option<PathBuf>,
) -> ArchiverRunConfig {
    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.to_path_buf(),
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

    ArchiverRunConfig {
        stream_config: sc,
        archives,
        retention_days,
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

async fn poll_until<F>(timeout: Duration, mut cond: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

#[tokio::test]
async fn default_unlimited_retention_preserves_old_files_while_archiving_live_records() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("unlimited.shm");
    let sds_dir = dir.path().join("sds");
    let bud_dir = dir.path().join("bud");
    let dlog_dir = dir.path().join("dlog");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    let old_date = days_ago_yday(120);
    let old_sds = write_seed_file(&sds_dir, &sds_rel("XX", "OLD1", old_date), b"old-sds");
    let old_bud = write_seed_file(&bud_dir, &bud_rel("XX", "OLD1", old_date), b"old-bud");
    let old_dlog = write_seed_file(&dlog_dir, &dlog_rel("XX", "OLD1", old_date), b"old-dlog");

    let cfg = build_shm_config(
        &shm_path,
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
            ArchiveTarget {
                layout: ArchiveLayout::Dlog,
                path: dlog_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
        ],
        DEFAULT_RETENTION_DAYS,
        None,
    );
    assert!(!cfg.has_retention_enabled());

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    let today = utc_today_yday();
    let raw = build_ms2_yday("XX", "LIVE", today, 1, 1);
    let frame = WaveformEnvelope::from_mseed_record(1, raw)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&frame).unwrap();

    let live_sds = sds_dir.join(sds_rel("XX", "LIVE", today));
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&live_sds).is_ok_and(|m| m.len() == 512)
        })
        .await,
        "live record should be archived"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver shutdown timeout")
        .unwrap()
        .unwrap();

    assert_eq!(summary.records_archived, 1);
    assert!(old_sds.exists());
    assert!(old_bud.exists());
    assert!(old_dlog.exists());
}

#[tokio::test]
async fn startup_sweep_prunes_expired_files_and_empty_dirs_while_archiving_live_records() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("startup.shm");
    let sds_dir = dir.path().join("sds");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    let expired_far = days_ago_yday(40);
    let expired_boundary = days_ago_yday(8);
    let kept_boundary = days_ago_yday(7);
    let today = utc_today_yday();

    let expired_far_file = write_seed_file(&sds_dir, &sds_rel("XX", "EXP1", expired_far), b"exp1");
    // Touch mtime to now: retention must still prune strictly by parsed UTC YYYY.DDD.
    let f = fs::OpenOptions::new()
        .write(true)
        .open(&expired_far_file)
        .unwrap();
    f.set_times(FileTimes::new().set_modified(SystemTime::now()))
        .unwrap();
    drop(f);

    let expired_boundary_file =
        write_seed_file(&sds_dir, &sds_rel("XX", "EXP2", expired_boundary), b"exp2");
    let kept_boundary_file =
        write_seed_file(&sds_dir, &sds_rel("XX", "KEEP", kept_boundary), b"keep");
    let kept_today_file = write_seed_file(&sds_dir, &sds_rel("XX", "TDAY", today), b"today");

    let cfg = build_shm_config(
        &shm_path,
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        7,
        None,
    );

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    // Wait for startup sweep to prune expired files and empty parent dirs (a pause apart).
    let expired_far_dir = sds_dir.join(format!("{:04}/XX/EXP1", expired_far.0));
    assert!(
        poll_until(Duration::from_secs(2), || {
            !expired_far_file.exists()
                && !expired_boundary_file.exists()
                && !expired_far_dir.exists()
        })
        .await,
        "startup sweep should prune expired files and their empty directories"
    );

    assert!(sds_dir.exists());
    assert!(kept_boundary_file.exists());
    assert!(kept_today_file.exists());

    // Live ingestion continues uninterrupted.
    let raw = build_ms2_yday("XX", "LIVE", today, 10, 1);
    let frame = WaveformEnvelope::from_mseed_record(10, raw)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&frame).unwrap();

    let live_file = sds_dir.join(sds_rel("XX", "LIVE", today));
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&live_file).is_ok_and(|m| m.len() == 512)
        })
        .await,
        "live record should be archived after startup sweep"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(summary.records_archived, 1);
}

#[tokio::test]
async fn later_sweep_prunes_newly_created_expired_files_and_protects_open_fds() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("periodic.shm");
    let sds_dir = dir.path().join("sds");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    let cfg = build_shm_config(
        &shm_path,
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        7,
        None,
    );

    let old_date = days_ago_yday(30);
    write_seed_file(&sds_dir, &sds_rel("XX", "BOOT", old_date), b"dead");

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg.clone(), Some(rx), Arc::clone(&shutdown)));

    // The canary's year directory is the last thing the sweep removes.
    let canary_year_dir = sds_dir.join(format!("{:04}", old_date.0));
    // Let the startup sweep finish first: it only protects FDs that were open when it started,
    // so it could delete the expired-dated file this test is about to open.
    assert!(
        poll_until(Duration::from_secs(3), || !canary_year_dir.exists()).await,
        "startup sweep should prune the canary"
    );

    // Archive an old-dated record so ArchiveSet opens and holds its FD open across sweeps.
    let r1 = build_ms2_yday("XX", "OPEN", old_date, 1, 1);
    let f1 = WaveformEnvelope::from_mseed_record(1, r1)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&f1).unwrap();

    let open_file = sds_dir.join(sds_rel("XX", "OPEN", old_date));
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&open_file).is_ok_and(|m| m.len() == 512)
        })
        .await,
        "initial record for OPEN should be archived"
    );

    // Drop an unopened expired file after startup; the next sweep (here: on reload) must prune it.
    let dead_file = write_seed_file(&sds_dir, &sds_rel("XX", "DEAD", old_date), b"dead");
    tx.send(DaemonControlEvent::Reload(Box::new(cfg))).unwrap();
    assert!(
        poll_until(Duration::from_secs(3), || !dead_file.exists()).await,
        "later sweep should prune newly created expired file"
    );
    // The sweep pauses after the delete, so the emptied directory goes a moment later.
    let dead_dir = sds_dir.join(format!("{:04}/XX/DEAD", old_date.0));
    assert!(
        poll_until(Duration::from_secs(3), || !dead_dir.exists()).await,
        "later sweep should remove the emptied directory"
    );

    // Open FD for OPEN must remain protected and accept subsequent writes.
    assert!(open_file.exists());
    let r2 = build_ms2_yday("XX", "OPEN", old_date, 2, 2);
    let f2 = WaveformEnvelope::from_mseed_record(2, r2)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&f2).unwrap();

    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&open_file).is_ok_and(|m| m.len() == 1024)
        })
        .await,
        "open old-dated file should remain writable across a later purge"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(summary.records_archived, 2);
}

#[cfg(target_os = "linux")]
fn open_fd_names_for(target: &Path) -> Vec<std::ffi::OsString> {
    let Ok(canon) = fs::canonicalize(target) else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir("/proc/self/fd") else {
        return Vec::new();
    };
    let mut fds = Vec::new();
    for entry in entries.flatten() {
        if let Ok(link) = fs::read_link(entry.path())
            && link == canon
        {
            fds.push(entry.file_name());
        }
    }
    fds.sort();
    fds
}

#[tokio::test]
async fn reload_enables_and_disables_retention_while_preserving_open_fds() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("reload.shm");
    let sds_dir = dir.path().join("sds");
    let mut writer = ShmRingWriter::create(&shm_path, 32, 2048).unwrap();

    let old_date = days_ago_yday(45);
    let today = utc_today_yday();
    let exp1 = write_seed_file(&sds_dir, &sds_rel("XX", "EXP1", old_date), b"exp1");

    let archive_target = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: sds_dir.to_string_lossy().into_owned(),
        retention_days: None,
    };
    let cfg_disabled = build_shm_config(&shm_path, vec![archive_target.clone()], 0, None);

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg_disabled, Some(rx), Arc::clone(&shutdown)));

    // Archive one old-dated record (OLDFD) and one today record (LIVE) while retention=0.
    let f_old1 =
        WaveformEnvelope::from_mseed_record(1, build_ms2_yday("XX", "OLDFD", old_date, 1, 1))
            .unwrap()
            .to_ipc_frame()
            .unwrap();
    let f_live1 = WaveformEnvelope::from_mseed_record(2, build_ms2_yday("XX", "LIVE", today, 2, 1))
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&f_old1).unwrap();
    writer.write_frame(&f_live1).unwrap();

    let oldfd_file = sds_dir.join(sds_rel("XX", "OLDFD", old_date));
    let live_file = sds_dir.join(sds_rel("XX", "LIVE", today));
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&oldfd_file).is_ok_and(|m| m.len() == 512)
                && fs::metadata(&live_file).is_ok_and(|m| m.len() == 512)
        })
        .await,
        "initial records should be archived"
    );
    assert!(exp1.exists());

    #[cfg(target_os = "linux")]
    let fds_before = open_fd_names_for(&oldfd_file);
    #[cfg(target_os = "linux")]
    assert!(
        !fds_before.is_empty(),
        "expected OLDFD file descriptor to be held open before reload"
    );

    // Retention-only reload: enable retention_days = 30 on the same archive target.
    let cfg_enabled = build_shm_config(&shm_path, vec![archive_target.clone()], 30, None);
    tx.send(DaemonControlEvent::Reload(Box::new(cfg_enabled)))
        .unwrap();

    assert!(
        poll_until(Duration::from_secs(2), || !exp1.exists()).await,
        "retention-enabling reload should promptly prune expired file"
    );
    assert!(
        oldfd_file.exists(),
        "open old-dated FD must stay protected and preserved across retention-only reload"
    );
    #[cfg(target_os = "linux")]
    assert_eq!(
        open_fd_names_for(&oldfd_file),
        fds_before,
        "retention-only reload must preserve existing open FD without closing/reopening"
    );

    // Subsequent writes to both streams continue cleanly after reload.
    let f_old2 =
        WaveformEnvelope::from_mseed_record(3, build_ms2_yday("XX", "OLDFD", old_date, 3, 2))
            .unwrap()
            .to_ipc_frame()
            .unwrap();
    let f_live2 = WaveformEnvelope::from_mseed_record(4, build_ms2_yday("XX", "LIVE", today, 4, 2))
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&f_old2).unwrap();
    writer.write_frame(&f_live2).unwrap();

    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&oldfd_file).is_ok_and(|m| m.len() == 1024)
                && fs::metadata(&live_file).is_ok_and(|m| m.len() == 1024)
        })
        .await,
        "subsequent records should archive cleanly after retention reload"
    );

    // Reload back to retention_days = 0 -> further pruning must stop.
    let cfg_redisabled = build_shm_config(&shm_path, vec![archive_target], 0, None);
    tx.send(DaemonControlEvent::Reload(Box::new(cfg_redisabled.clone())))
        .unwrap();

    // Send a marker packet and wait for it to flush so we know the reload has been processed.
    let f_live3 = WaveformEnvelope::from_mseed_record(5, build_ms2_yday("XX", "LIVE", today, 5, 3))
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&f_live3).unwrap();
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&live_file).is_ok_and(|m| m.len() == 1536)
        })
        .await
    );

    let exp2 = write_seed_file(&sds_dir, &sds_rel("XX", "EXP2", old_date), b"exp2");
    tx.send(DaemonControlEvent::Reload(Box::new(cfg_redisabled)))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        exp2.exists(),
        "reload disabling retention must stop pruning"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(summary.records_archived, 5);
}

#[tokio::test]
async fn shutdown_cancels_and_awaits_in_flight_purge_and_persists_state_cleanly() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("shutdown.shm");
    let sds_dir = dir.path().join("sds");
    let state_path = dir.path().join("crustarc.state");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    // Seed 400 expired files so startup sweep has non-trivial work when shutdown fires.
    let old_date = days_ago_yday(30);
    for sta_idx in 0..20 {
        for ch_idx in 0..20 {
            let rel = format!(
                "{:04}/XX/S{sta_idx:02}/C{ch_idx:02}.D/XX.S{sta_idx:02}.00.C{ch_idx:02}.D.{:04}.{:03}",
                old_date.0, old_date.0, old_date.1
            );
            write_seed_file(&sds_dir, &rel, b"old-data");
        }
    }

    let mut cfg = build_shm_config(
        &shm_path,
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        7,
        Some(state_path.clone()),
    );
    // Keep buffered until shutdown flush so we also verify clean buffer flush + state save.
    cfg.buffer_blocks = 100;

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg, Some(rx), Arc::clone(&shutdown)));

    let today = utc_today_yday();
    for (seq, sta) in [(1u64, "L1"), (2u64, "L2")] {
        let raw = build_ms2_yday("XX", sta, today, seq as i32, seq as u8);
        let frame = WaveformEnvelope::from_mseed_record(seq, raw)
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    let l1_file = sds_dir.join(sds_rel("XX", "L1", today));
    let l2_file = sds_dir.join(sds_rel("XX", "L2", today));
    assert!(
        poll_until(Duration::from_secs(2), || {
            l1_file.exists() && l2_file.exists()
        })
        .await,
        "live files should be opened before shutdown"
    );

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver must cancel/await in-flight purge and shut down promptly")
        .unwrap()
        .unwrap();

    assert_eq!(summary.records_archived, 2);
    assert_eq!(fs::metadata(&l1_file).unwrap().len(), 512);
    assert_eq!(fs::metadata(&l2_file).unwrap().len(), 512);
    assert!(state_path.exists(), "state file must be saved on shutdown");

    let (parsed, warnings) = StateFile::parse(&fs::read_to_string(&state_path).unwrap());
    assert!(warnings.is_empty());
    let l2_entry = parsed
        .entries
        .iter()
        .find(|e| e.station_id == "XX_L2")
        .expect("expected XX_L2 in saved state file");
    assert_eq!(l2_entry.sequence, Some(2));
}

#[tokio::test]
async fn custom_layout_target_is_skipped_and_preserves_files_across_sweeps() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("custom.shm");
    let custom_dir = dir.path().join("custom");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 2048).unwrap();

    let old_date = days_ago_yday(100);
    let old_custom = write_seed_file(
        &custom_dir,
        &format!(
            "custom_{:04}/XX.CUST.BHZ.{:04}.{:03}",
            old_date.0, old_date.0, old_date.1
        ),
        b"keep-custom",
    );

    let cfg = build_shm_config(
        &shm_path,
        vec![ArchiveTarget {
            layout: ArchiveLayout::Custom,
            path: format!("{}/custom_%Y/%n.%s.%c.%Y.%j", custom_dir.display()),
            retention_days: Some(7),
        }],
        7,
        None,
    );

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let arch_task = tokio::spawn(run_archiver(cfg.clone(), Some(rx), Arc::clone(&shutdown)));

    let today = utc_today_yday();
    let raw = build_ms2_yday("XX", "CUST", today, 1, 1);
    let frame = WaveformEnvelope::from_mseed_record(1, raw)
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    writer.write_frame(&frame).unwrap();

    let live_custom = custom_dir.join(format!(
        "custom_{:04}/XX.CUST.BHZ.{:04}.{:03}",
        today.0, today.0, today.1
    ));
    assert!(
        poll_until(Duration::from_secs(2), || {
            fs::metadata(&live_custom).is_ok_and(|m| m.len() == 512)
        })
        .await,
        "custom layout live record should be archived"
    );

    // A second sweep (on reload) must leave the custom target untouched too.
    tx.send(DaemonControlEvent::Reload(Box::new(cfg))).unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(old_custom.exists());

    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_waiters();
    let summary = tokio::time::timeout(Duration::from_secs(2), arch_task)
        .await
        .expect("archiver shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(summary.records_archived, 1);
}
