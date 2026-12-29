//! Segmented Ringbuffer (#121): rotation, whole-segment eviction, restart, torn writes, filtered
//! reads and config errors, all through the public API and the ring directory.

use std::fs;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use seedcrust::SeedcrustService;
use seedcrust::config::SeedcrustConfig;
use seedcrust::ringbuffer::RingBuffer;
use tempfile::TempDir;

/// Slot of one 512 B record: 40 B header + payload.
const SLOT: usize = 552;
/// Four records per segment.
const SEGMENT: usize = 4 * SLOT;

fn rec(sta: &str) -> Vec<u8> {
    let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn open(path: &Path, segments: usize) -> RingBuffer {
    RingBuffer::open_with_segment_bytes(path, segments * SEGMENT, SEGMENT).unwrap()
}

fn files(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .collect();
    out.sort();
    out
}

fn seqs(rb: &RingBuffer) -> Vec<u64> {
    rb.read_from(1, usize::MAX)
        .unwrap()
        .0
        .iter()
        .map(|p| p.seq)
        .collect()
}

#[test]
fn rotation_evicts_whole_segments_and_counts_them() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 3);
    for _ in 0..20 {
        rb.append(&rec("SEG")).unwrap();
    }
    let names: Vec<String> = files(&path, "seg")
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        [
            "0000000000000009.seg",
            "000000000000000d.seg",
            "0000000000000011.seg"
        ]
    );
    // One sidecar per sealed segment still on disk, none left behind by eviction.
    assert_eq!(files(&path, "idx").len(), 2);
    assert_eq!((rb.oldest_seq(), rb.newest_seq()), (Some(9), Some(20)));
    assert_eq!(rb.len(), 12);
    assert_eq!(seqs(&rb), (9..=20).collect::<Vec<u64>>());
    assert_eq!(rb.evicted_since("XX_SEG", 1), Some(8));
    assert_eq!(rb.evicted_since("XX_SEG", 8), Some(1));
    assert_eq!(rb.evicted_since("XX_SEG", 9), None);
    let st = &rb.station_stats()["XX_SEG"];
    assert_eq!((st.begin_seq, st.end_seq), (9, 20));
    assert_eq!(st.streams.values().next().unwrap().packet_count, 12);
}

/// Sealed segments are zeroed before reopening: their records can only still be indexed if the
/// restart trusted the sidecar and scanned the open segment alone.
#[test]
fn restart_scans_only_the_open_segment() {
    for clean in [true, false] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ring");
        let epoch = {
            let mut rb = open(&path, 8);
            for _ in 0..10 {
                rb.append(&rec("SEG")).unwrap();
            }
            if clean {
                rb.graceful_shutdown().unwrap();
            }
            rb.epoch()
        };
        for sealed in &files(&path, "seg")[..2] {
            let len = fs::metadata(sealed).unwrap().len() as usize;
            fs::write(sealed, vec![0u8; len]).unwrap();
        }
        let rb = open(&path, 8);
        assert_eq!(rb.recovered_from_scan(), !clean, "clean={clean}");
        assert_eq!((rb.len(), rb.next_seq(), rb.epoch()), (10, 11, epoch));
        assert_eq!(rb.station_stats()["XX_SEG"].begin_seq, 1);
        assert_eq!(seqs(&rb), vec![9, 10], "corrupt slots are never served");
    }
}

#[test]
fn crash_mid_seal_rescans_segments_with_missing_or_corrupt_sidecar() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    {
        let mut rb = open(&path, 8);
        for _ in 0..10 {
            rb.append(&rec("SEG")).unwrap();
        }
    }
    let idx = files(&path, "idx");
    fs::remove_file(&idx[0]).unwrap();
    let mut torn = fs::read(&idx[1]).unwrap();
    torn.truncate(torn.len() / 2);
    fs::write(&idx[1], torn).unwrap();

    let rb = open(&path, 8);
    assert_eq!(rb.len(), 10);
    assert_eq!(seqs(&rb), (1..=10).collect::<Vec<u64>>());
    assert_eq!(files(&path, "idx"), idx, "sidecars are rewritten");
}

#[test]
fn torn_write_at_the_tail_is_dropped_and_its_sequence_reused() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    {
        let mut rb = open(&path, 8);
        for _ in 0..6 {
            rb.append(&rec("SEG")).unwrap();
        }
    }
    let tail = files(&path, "seg").pop().unwrap();
    let len = fs::metadata(&tail).unwrap().len();
    let f = fs::OpenOptions::new().write(true).open(&tail).unwrap();
    f.set_len(len - 100).unwrap();

    {
        let mut rb = open(&path, 8);
        assert!(rb.recovered_from_scan());
        assert_eq!((rb.newest_seq(), rb.next_seq()), (Some(5), 6));
        assert_eq!(fs::metadata(&tail).unwrap().len(), SLOT as u64);
        assert_eq!(rb.append(&rec("SEG")).unwrap().seq, 6);
    }
    assert_eq!(seqs(&open(&path, 8)), (1..=6).collect::<Vec<u64>>());
}

#[test]
fn filtered_read_skips_segments_without_wanted_streams() {
    let dir = TempDir::new().unwrap();
    let mut rb = open(&dir.path().join("ring"), 16);
    for _ in 0..40 {
        rb.append(&rec("BUSY")).unwrap();
    }
    rb.append(&rec("QUIET")).unwrap();

    let mut scanned = 0;
    let (mut cursor, mut got) = (1, Vec::new());
    for _ in 0..3 {
        let (pkts, next) = rb
            .read_from_selected(
                cursor,
                8,
                8,
                |station, _, _| station == "XX_QUIET",
                |e| {
                    scanned += 1;
                    e.station_id == "XX_QUIET"
                },
            )
            .unwrap();
        got.extend(pkts.iter().map(|p| p.seq));
        cursor = next;
    }
    assert_eq!(got, vec![41]);
    assert_eq!(cursor, 42);
    assert_eq!(scanned, 1, "only the open segment's record was looked at");
}

#[test]
fn filtered_read_seeks_within_a_segment_to_the_wanted_stream() {
    let dir = TempDir::new().unwrap();
    let mut rb = open(&dir.path().join("ring"), 16);
    for sta in ["BUSY", "BUSY", "QUIET", "BUSY", "BUSY"] {
        rb.append(&rec(sta)).unwrap();
    }
    let mut seen = Vec::new();
    rb.read_from_selected(
        1,
        8,
        8,
        |station, _, _| station == "XX_QUIET",
        |e| {
            seen.push(e.seq);
            false
        },
    )
    .unwrap();
    assert_eq!(seen, vec![3, 4, 5]);
}

#[test]
fn losing_the_segments_behind_a_clean_stop_changes_the_epoch() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let epoch = {
        let mut rb = open(&path, 8);
        rb.append(&rec("SEG")).unwrap();
        rb.graceful_shutdown().unwrap();
        rb.epoch()
    };
    assert_eq!(open(&path, 8).epoch(), epoch);
    for seg in files(&path, "seg") {
        fs::remove_file(seg).unwrap();
    }
    let rb = open(&path, 8);
    assert_eq!(rb.next_seq(), 1);
    assert_ne!(rb.epoch(), epoch);
}

#[test]
fn record_larger_than_a_segment_is_refused() {
    let dir = TempDir::new().unwrap();
    let mut rb = RingBuffer::open_with_segment_bytes(dir.path().join("r"), 8192, 1024).unwrap();
    let sid = SourceId::from_nslc("XX", "BIG", "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.record_len = 2048;
    let big = pack_v2(&opts, SampleSlice::I32(&[1]))
        .unwrap()
        .0
        .pop()
        .unwrap();
    let err = rb.append(&big).unwrap_err().to_string();
    assert!(err.contains("exceeds"), "{err}");
}

async fn start_error(tweak: impl FnOnce(&mut SeedcrustConfig, &Path)) -> String {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.shm.enabled = false;
    tweak(&mut cfg, dir.path());
    SeedcrustService::start(cfg, &root, None)
        .await
        .err()
        .expect("start must fail")
}

#[tokio::test]
async fn config_errors_fail_startup() {
    let err = start_error(|cfg, dir| {
        let file = dir.join("ring.bin");
        fs::write(&file, b"legacy").unwrap();
        cfg.ringbuffer.path = file.to_string_lossy().into_owned();
    })
    .await;
    assert!(err.contains("must be a directory"), "{err}");

    let err = start_error(|cfg, _| {
        cfg.ringbuffer.size_bytes = 100 * 1024;
        cfg.ringbuffer.segment_bytes = 64 * 1024;
    })
    .await;
    assert!(err.contains("2 * segment_bytes"), "{err}");

    let err = start_error(|cfg, _| cfg.ringbuffer.segment_bytes = 4096).await;
    assert!(err.contains("segment_bytes"), "{err}");
}

/// The default directory sits next to the legacy `ring.bin`, which is left alone.
#[tokio::test]
async fn default_path_is_a_directory_and_legacy_ring_bin_is_kept() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let data = dir.path().join("var/data/seedcrust");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("ring.bin"), b"legacy").unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.shm.enabled = false;
    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    svc.pipeline.ingest_record(&rec("SEG")).unwrap();
    svc.shutdown().await;

    assert_eq!(files(&data.join("ring"), "seg").len(), 1);
    assert_eq!(fs::read(data.join("ring.bin")).unwrap(), b"legacy");
}

/// A sidecar left behind (segments deleted by hand, lost directory entry) could otherwise describe
/// a later segment of the same name and length.
#[test]
fn leftover_files_are_never_taken_for_current_ones() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    fs::create_dir(&path).unwrap();
    fs::write(path.join("0000000000000001.idx"), b"stale").unwrap();
    fs::write(path.join("1.seg"), b"not ours").unwrap();

    let mut rb = open(&path, 8);
    rb.append(&rec("SEG")).unwrap();
    assert!(files(&path, "idx").is_empty(), "new segment, no sidecar");
    drop(rb);

    fs::write(path.join("0000000000000001.idx"), b"stale").unwrap();
    assert_eq!(open(&path, 8).len(), 1);
    assert!(files(&path, "idx").is_empty(), "the open segment has none");
}

#[test]
fn resume_inside_a_sealed_segment_skips_it_when_no_wanted_stream_is_left() {
    let dir = TempDir::new().unwrap();
    let mut rb = open(&dir.path().join("ring"), 16);
    for sta in ["BUSY", "BUSY", "BUSY", "BUSY", "QUIET"] {
        rb.append(&rec(sta)).unwrap();
    }
    let mut looked = 0;
    let (pkts, next) = rb
        .read_from_selected(
            3,
            8,
            8,
            |station, _, _| station == "XX_QUIET",
            |e| {
                looked += 1;
                e.station_id == "XX_QUIET"
            },
        )
        .unwrap();
    assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![5]);
    assert_eq!(next, 6);
    assert_eq!(looked, 1, "the BUSY tail of the sealed segment was read");
}

#[test]
fn a_smaller_budget_is_enforced_at_startup() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    {
        let mut rb = open(&path, 8);
        for _ in 0..20 {
            rb.append(&rec("SEG")).unwrap();
        }
        rb.graceful_shutdown().unwrap();
    }
    let rb = open(&path, 3);
    assert_eq!(files(&path, "seg").len(), 3);
    assert_eq!(rb.oldest_seq(), Some(9));
}

#[test]
fn a_shut_down_ring_refuses_appends() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    // Fill the open segment, so the refused append would otherwise start a new one.
    for _ in 0..4 {
        rb.append(&rec("SEG")).unwrap();
    }
    rb.graceful_shutdown().unwrap();
    let err = rb.append(&rec("SEG")).unwrap_err().to_string();
    assert!(err.contains("closed"), "{err}");
    assert_eq!(files(&path, "seg").len(), 1);
    drop(rb);
    assert!(!open(&path, 8).recovered_from_scan());
}

/// A directory in the segment's place makes `unlink` fail, without needing permissions games.
#[test]
fn a_failed_unlink_is_not_counted_as_an_eviction() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 3);
    for _ in 0..12 {
        rb.append(&rec("SEG")).unwrap();
    }
    let oldest = files(&path, "seg").remove(0);
    fs::remove_file(&oldest).unwrap();
    fs::create_dir(&oldest).unwrap();

    for _ in 0..5 {
        rb.append(&rec("SEG")).unwrap();
    }
    assert_eq!((rb.len(), rb.oldest_seq()), (17, Some(1)));
    assert_eq!(rb.evicted_since("XX_SEG", 1), None);
    assert_eq!(rb.station_stats()["XX_SEG"].begin_seq, 1);

    // Once it can be removed (or is gone), the ring gets back under budget.
    fs::remove_dir(&oldest).unwrap();
    rb.append(&rec("SEG")).unwrap();
    for _ in 0..3 {
        rb.append(&rec("SEG")).unwrap();
    }
    assert_eq!(files(&path, "seg").len(), 3);
    assert_eq!(rb.evicted_since("XX_SEG", 1), Some(12));
}

/// Replace a file with a symlink to itself: `open` then fails with ELOOP, not `NotFound`.
fn make_unopenable(path: &Path) {
    fs::remove_file(path).unwrap();
    std::os::unix::fs::symlink(path, path).unwrap();
}

#[test]
fn shutdown_syncs_sealed_segments_before_marking_the_ring_clean() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..6 {
        rb.append(&rec("SEG")).unwrap();
    }
    let sealed = files(&path, "seg").remove(0);
    let saved = dir.path().join("saved");
    fs::copy(&sealed, &saved).unwrap();
    // Forget the pending writeback range, as after an earlier flush tick.
    let _ = rb.take_writeback();
    make_unopenable(&sealed);
    rb.graceful_shutdown().unwrap_err();
    drop(rb);

    fs::remove_file(&sealed).unwrap();
    fs::copy(&saved, &sealed).unwrap();
    assert!(open(&path, 8).recovered_from_scan(), "no clean marker");
}

#[test]
fn shutdown_with_a_missing_segment_leaves_no_clean_marker() {
    // A sealed one, and the open one whose descriptor the ring still holds.
    for victim in [0, 1] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ring");
        let mut rb = open(&path, 8);
        for _ in 0..6 {
            rb.append(&rec("SEG")).unwrap();
        }
        fs::remove_file(&files(&path, "seg")[victim]).unwrap();
        rb.graceful_shutdown().unwrap_err();
        drop(rb);
        assert!(open(&path, 8).recovered_from_scan(), "victim={victim}");
    }
}

/// After a failed sync the page cache cannot be trusted, so Sequences already handed out may not
/// be on disk: a restart in the same boot must not keep the epoch (a deadline, by contrast, can).
#[test]
fn a_shutdown_that_fails_to_sync_makes_the_next_start_a_new_epoch() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..6 {
        rb.append(&rec("SEG")).unwrap();
    }
    let epoch = rb.epoch();
    let sealed = files(&path, "seg").remove(0);
    let saved = dir.path().join("saved");
    fs::copy(&sealed, &saved).unwrap();
    make_unopenable(&sealed);
    rb.graceful_shutdown().unwrap_err();
    drop(rb);
    fs::remove_file(&sealed).unwrap();
    fs::copy(&saved, &sealed).unwrap();

    let rb = open(&path, 8);
    assert!(rb.recovered_from_scan());
    assert_ne!(rb.epoch(), epoch);
}

#[test]
fn a_shutdown_past_its_deadline_leaves_no_clean_marker() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..10 {
        rb.append(&rec("SEG")).unwrap();
    }
    let epoch = rb.epoch();
    let err = rb
        .graceful_shutdown_before(Instant::now())
        .unwrap_err()
        .to_string();
    assert!(err.contains("3 segments"), "{err}");
    drop(rb);

    let mut rb = open(&path, 8);
    assert!(rb.recovered_from_scan(), "no clean marker");
    assert_eq!(rb.epoch(), epoch, "unclean in the same boot");
    rb.graceful_shutdown_before(Instant::now() + Duration::from_secs(60))
        .unwrap();
    drop(rb);
    assert!(!open(&path, 8).recovered_from_scan());
}

#[test]
fn an_unreadable_sealed_segment_fails_the_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..10 {
        rb.append(&rec("SEG")).unwrap();
    }
    let second = files(&path, "seg").remove(1);
    // `open` fails (ELOOP).
    make_unopenable(&second);
    let err = rb.read_from(1, usize::MAX).unwrap_err().to_string();
    assert!(err.contains("0000000000000005.seg"), "{err}");
    // What was read before it is still served.
    assert_eq!(rb.read_from(1, 4).unwrap().1, 5);

    // `open` works but `pread` fails (EISDIR).
    fs::remove_file(&second).unwrap();
    fs::create_dir(&second).unwrap();
    rb.read_from(5, usize::MAX).unwrap_err();
}

#[test]
fn a_planned_read_needs_no_ring_lock_and_survives_eviction() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 3);
    for _ in 0..12 {
        rb.append(&rec("SEG")).unwrap();
    }
    let all = |_: &str, _: &SourceId, _: char| true;
    let stale = rb.plan_read(1, usize::MAX, all);
    let live = rb.plan_read(9, usize::MAX, all);
    for _ in 0..8 {
        rb.append(&rec("SEG")).unwrap();
    }
    // The planned segments are gone: nothing is read and the cursor stays, so the next read
    // sees that it was lapped.
    let (pkts, cursor, _) = stale
        .read(usize::MAX, usize::MAX, &mut None, |_| true)
        .unwrap();
    assert!(pkts.is_empty());
    assert_eq!(cursor, 1);
    assert_eq!(seqs(&rb).first(), Some(&9));
    // The segment that was open when planned is still read, through the descriptor it holds.
    for _ in 0..8 {
        rb.append(&rec("SEG")).unwrap();
    }
    let (pkts, cursor, _) = live
        .read(usize::MAX, usize::MAX, &mut None, |_| true)
        .unwrap();
    assert_eq!(
        pkts.iter().map(|p| p.seq).collect::<Vec<_>>(),
        vec![9, 10, 11, 12]
    );
    assert_eq!(cursor, 13);
}

/// Deleted by hand, not evicted: the ring still lists it, so reading past it would report success
/// for lost records.
#[test]
fn a_segment_deleted_behind_the_ring_fails_the_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..10 {
        rb.append(&rec("SEG")).unwrap();
    }
    fs::remove_file(&files(&path, "seg")[0]).unwrap();
    let err = rb.read_from(1, usize::MAX).unwrap_err().to_string();
    assert!(err.contains("0000000000000001.seg"), "{err}");
}

#[test]
fn a_segment_truncated_after_indexing_fails_the_read() {
    // At a slot boundary and inside a record.
    for keep in [2 * SLOT, 2 * SLOT + 100] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ring");
        let mut rb = open(&path, 8);
        for _ in 0..10 {
            rb.append(&rec("SEG")).unwrap();
        }
        let sealed = files(&path, "seg").remove(0);
        let f = fs::OpenOptions::new().write(true).open(&sealed).unwrap();
        f.set_len(keep as u64).unwrap();
        let err = rb.read_from(1, usize::MAX).unwrap_err().to_string();
        assert!(err.contains("0000000000000001.seg"), "{keep}: {err}");
        assert!(err.contains("ends before"), "{keep}: {err}");
    }
}

#[test]
fn a_bounded_read_opens_nothing_past_its_end() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    {
        let mut rb = open(&path, 8);
        for _ in 0..10 {
            rb.append(&rec("SEG")).unwrap();
        }
    }
    // Slot 4 lost, as after a crash: a hole right before the bound.
    let first = files(&path, "seg").remove(0);
    let mut bytes = fs::read(&first).unwrap();
    bytes[3 * SLOT..].fill(0);
    fs::write(&first, bytes).unwrap();
    fs::remove_file(files(&path, "idx").remove(0)).unwrap();
    let rb = open(&path, 8);
    make_unopenable(&files(&path, "seg")[1]);

    let (pkts, cursor, _) = rb
        .plan_read(1, usize::MAX, |_, _, _| true)
        .until(5)
        .read(usize::MAX, usize::MAX, &mut None, |_| true)
        .unwrap();
    assert_eq!(
        pkts.iter().map(|p| p.seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(cursor, 5, "or the reader asks again for ever");
}

/// A backfill goes on from where the last batch stopped, on the descriptor it already has.
#[test]
fn a_resumed_read_keeps_its_segment_open() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..10 {
        rb.append(&rec("SEG")).unwrap();
    }
    let all = |_: &str, _: &SourceId, _: char| true;
    let mut resume = None;
    let mut got = Vec::new();
    let mut cursor = 1;
    while cursor < rb.next_seq() {
        let (pkts, next, _) = rb
            .plan_read(cursor, 3, all)
            .read(3, 3, &mut resume, |_| true)
            .unwrap();
        got.extend(pkts.iter().map(|p| p.seq));
        cursor = next;
        if got.len() == 3 {
            // Would fail any new `open` of the first segment.
            make_unopenable(&files(&path, "seg")[0]);
        }
    }
    assert_eq!(got, (1..=10).collect::<Vec<u64>>());
    // A read that goes back does not use the position left further on.
    let (pkts, _, _) = rb
        .plan_read(5, 3, all)
        .read(3, 3, &mut resume, |_| true)
        .unwrap();
    assert_eq!(
        pkts.iter().map(|p| p.seq).collect::<Vec<_>>(),
        vec![5, 6, 7]
    );
}

#[test]
fn shutdown_refuses_a_sealed_segment_that_is_not_the_indexed_file() {
    for replace_with_dir in [true, false] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ring");
        let mut rb = open(&path, 8);
        for _ in 0..6 {
            rb.append(&rec("SEG")).unwrap();
        }
        let sealed = files(&path, "seg")[0].clone();
        if replace_with_dir {
            fs::remove_file(&sealed).unwrap();
            fs::create_dir(&sealed).unwrap();
        } else {
            let f = fs::OpenOptions::new().write(true).open(&sealed).unwrap();
            f.set_len(SLOT as u64).unwrap();
        }
        assert!(
            rb.graceful_shutdown().is_err(),
            "replace_with_dir={replace_with_dir}"
        );
    }
}

/// Sealed segment 1 lost its last record and the open segment 5 lost everything, as after a
/// power cut: Sequence 4 is gone and `next_seq` is 5.
fn lost_tail_before_an_empty_open_segment(path: &Path) -> RingBuffer {
    {
        let mut rb = open(path, 8);
        for _ in 0..5 {
            rb.append(&rec("SEG")).unwrap();
        }
    }
    let cut = |first: u64, len: usize| {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(path.join(format!("{first:016x}.seg")))
            .unwrap();
        f.set_len(len as u64).unwrap();
    };
    cut(1, 3 * SLOT);
    cut(5, 0);
    open(path, 8)
}

#[test]
fn a_read_past_a_lost_tail_reaches_the_head_and_counts_the_loss() {
    let dir = TempDir::new().unwrap();
    let rb = lost_tail_before_an_empty_open_segment(&dir.path().join("ring"));
    assert_eq!(rb.next_seq(), 5);
    let all = |_: &str, _: &SourceId, _: char| true;
    let (pkts, cursor, lost) = rb
        .plan_read(1, 64, all)
        .read(64, 64, &mut None, |_| true)
        .unwrap();
    assert_eq!(pkts.len(), 3);
    // Sequence 4 is not coming back: the reader must not be left asking for it.
    assert_eq!((cursor, lost), (5, 1));
    let (pkts, cursor, lost) = rb
        .plan_read(4, 64, all)
        .read(64, 64, &mut None, |_| true)
        .unwrap();
    assert_eq!((pkts.len(), cursor, lost), (0, 5, 1));
}

#[test]
fn damaged_slots_inside_a_segment_are_counted_as_lost_once() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let mut rb = open(&path, 8);
    for _ in 0..12 {
        rb.append(&rec("SEG")).unwrap();
    }
    // Sequence 2 (middle), 8 (last of a sealed segment) and 9 (first of the open one): flip a
    // payload byte, so the checksum fails.
    for (first, slot) in [(1u64, 1usize), (5, 3), (9, 0)] {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(path.join(format!("{first:016x}.seg")))
            .unwrap();
        f.write_all_at(&[0xFF], (slot * SLOT + 100) as u64).unwrap();
    }
    let all = |_: &str, _: &SourceId, _: char| true;
    for batch in [64, 2] {
        let (mut cursor, mut lost_total, mut got) = (1, 0, Vec::new());
        let mut resume = None;
        while cursor < rb.next_seq() {
            let (pkts, next, lost) = rb
                .plan_read(cursor, batch, all)
                .read(batch, batch, &mut resume, |_| true)
                .unwrap();
            got.extend(pkts.iter().map(|p| p.seq));
            lost_total += lost;
            cursor = next;
        }
        assert_eq!(got, [1, 3, 4, 5, 6, 7, 10, 11, 12], "batch {batch}");
        assert_eq!((cursor, lost_total), (13, 3), "batch {batch}");
    }
}

/// A FETCH over a ring whose lost tail leaves the reader short of the head must still end.
#[tokio::test]
async fn fetch_over_a_lost_tail_ends() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    let seg = 16 * 1024; // 29 slots
    {
        let mut rb = RingBuffer::open_with_segment_bytes(&path, 8 * seg, seg).unwrap();
        for _ in 0..30 {
            rb.append(&rec("AAA")).unwrap();
        }
    }
    let cut = |first: u64, len: usize| {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(path.join(format!("{first:016x}.seg")))
            .unwrap();
        f.set_len(len as u64).unwrap();
    };
    cut(1, 28 * SLOT);
    cut(30, 0);

    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.shm.enabled = false;
    cfg.ringbuffer.path = path.to_string_lossy().into_owned();
    cfg.ringbuffer.size_bytes = 8 * seg;
    cfg.ringbuffer.segment_bytes = seg;
    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let mut tcp = tokio::net::TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"STATION AAA XX\r\nFETCH 000001\r\nEND\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut out))
        .await
        .expect("FETCH never ended")
        .unwrap();
    assert!(out.ends_with(b"END"));
    // Two `OK\r\n` replies, 28 records of 8 + 512 bytes, `END`.
    assert_eq!(out.len(), 2 * 4 + 28 * 520 + 3);
}

fn rec_at(sta: &str, cha: &str, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc("XX", sta, "00", cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, sec, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

/// What the retained records say about each stream, from the records themselves.
fn recount(rb: &RingBuffer) -> Vec<(String, String, u64, u64, NsTime, NsTime)> {
    let mut by_stream = std::collections::BTreeMap::new();
    for p in rb.read_from(1, usize::MAX).unwrap().0 {
        let e = by_stream
            .entry((p.station_id.clone(), p.source_id.channel_code()))
            .or_insert((u64::MAX, 0, p.start_time, p.end_time));
        e.0 = e.0.min(p.seq);
        e.1 += 1;
        e.2 = e.2.min(p.start_time);
        e.3 = e.3.max(p.end_time);
    }
    by_stream
        .into_iter()
        .map(|((sta, cha), (seq, n, b, e))| (sta, cha, seq, n, b, e))
        .collect()
}

fn from_stats(rb: &RingBuffer) -> Vec<(String, String, u64, u64, NsTime, NsTime)> {
    rb.station_stats()
        .values()
        .flat_map(|st| {
            st.streams.values().map(|s| {
                (
                    st.station_id.clone(),
                    s.channel.clone(),
                    s.begin_seq,
                    s.packet_count,
                    s.begin_time,
                    s.end_time,
                )
            })
        })
        .collect()
}

#[test]
fn stream_stats_survive_eviction_with_out_of_order_and_vanishing_streams() {
    let dir = TempDir::new().unwrap();
    let mut rb = open(&dir.path().join("ring"), 3);
    // `A` runs in order, `B` goes back in time now and then, `C` stops after a while, `D` shows
    // up late. Four slots per segment, so every few records one is evicted.
    for i in 0..60u8 {
        let t = i % 50;
        rb.append(&rec_at("A", "BHZ", t)).unwrap();
        let tb = if i % 7 == 3 { t.saturating_sub(30) } else { t };
        rb.append(&rec_at("B", "BHZ", tb)).unwrap();
        if i < 17 {
            rb.append(&rec_at("C", "BHZ", t)).unwrap();
        }
        if i > 30 {
            rb.append(&rec_at("D", "BHZ", t)).unwrap();
        }
        let (mut got, mut want) = (from_stats(&rb), recount(&rb));
        got.sort();
        want.sort();
        assert_eq!(got, want, "after round {i}");
    }
    assert!(rb.oldest_seq().unwrap() > 100, "evicted a lot");
    // The same stats, rebuilt from the sidecars, keep up through further evictions.
    rb.graceful_shutdown().unwrap();
    drop(rb);
    let mut rb = open(&dir.path().join("ring"), 3);
    for i in 0..20u8 {
        rb.append(&rec_at("A", "BHZ", i)).unwrap();
        rb.append(&rec_at("B", "BHZ", 40 + i)).unwrap();
        let (mut got, mut want) = (from_stats(&rb), recount(&rb));
        got.sort();
        want.sort();
        assert_eq!(got, want, "after reopen, round {i}");
    }
}

/// The flush task syncs each sealed segment once, outside the ring lock; shutdown then has only
/// what it left, and the open segment, to sync.
#[test]
fn shutdown_syncs_only_the_segments_the_flush_task_left() {
    let dir = TempDir::new().unwrap();
    let mut rb = open(&dir.path().join("ring"), 8);
    for _ in 0..10 {
        rb.append(&rec("SEG")).unwrap();
    }
    let tick = |rb: &mut RingBuffer| {
        let synced: Vec<u64> = rb
            .take_writeback()
            .into_iter()
            .filter_map(|w| w.flush().unwrap())
            .collect();
        rb.mark_synced(&synced);
        synced
    };
    // Segments 1 and 5 are sealed; the open one is never done before shutdown.
    assert_eq!(tick(&mut rb), [1, 5]);
    assert!(tick(&mut rb).is_empty(), "each sealed segment once");
    let err = rb
        .graceful_shutdown_before(Instant::now())
        .unwrap_err()
        .to_string();
    assert!(err.contains("1 segments"), "{err}");
    drop(rb);

    // A start after an unclean stop cannot know that, a start after a clean one does.
    let left = |path: &Path| {
        open(path, 8)
            .graceful_shutdown_before(Instant::now())
            .unwrap_err()
            .to_string()
    };
    let path = dir.path().join("ring");
    assert!(left(&path).contains("3 segments"));
    open(&path, 8).graceful_shutdown().unwrap();
    assert!(left(&path).contains("1 segments"));
}

#[test]
fn a_filtered_read_that_seeks_past_a_checkpoint_reports_no_loss() {
    let dir = TempDir::new().unwrap();
    let seg = 2000 * SLOT;
    let mut rb =
        RingBuffer::open_with_segment_bytes(dir.path().join("ring"), 8 * seg, seg).unwrap();
    for seq in 1..=4000u64 {
        let sta = if seq == 1500 || seq == 3500 {
            "QUIET"
        } else {
            "BUSY"
        };
        rb.append(&rec(sta)).unwrap();
    }
    let (pkts, _, lost) = rb
        .plan_read(1, 10_000, |station, _, _| station == "XX_QUIET")
        .read(64, 10_000, &mut None, |e| e.station_id == "XX_QUIET")
        .unwrap();
    assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), [1500, 3500]);
    assert_eq!(lost, 0, "an undamaged ring lost nothing");
}

#[test]
fn a_segment_sealed_after_a_clean_reopen_still_needs_a_sync() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ring");
    {
        let mut rb = open(&path, 8);
        for _ in 0..2 {
            rb.append(&rec("SEG")).unwrap();
        }
        rb.graceful_shutdown().unwrap();
    }
    // Clean reopen, then the open segment fills and is sealed; the flush task never ran.
    let mut rb = open(&path, 8);
    for _ in 0..4 {
        rb.append(&rec("SEG")).unwrap();
    }
    let err = rb
        .graceful_shutdown_before(Instant::now())
        .unwrap_err()
        .to_string();
    assert!(err.contains("2 segments"), "{err}");
}
