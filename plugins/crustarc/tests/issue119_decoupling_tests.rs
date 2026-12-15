//! #119: the SHM/socket reader must keep reading while the archive writer is stalled, and the
//! checkpoint must never move past records the writer has not archived.
//!
//! A stalled disk is simulated with a FIFO standing in for the SDS file of one station. Its pipe
//! is shrunk to one page and pre-filled, so the first 512-byte archive write blocks in the kernel
//! (like a hung disk) until the test drains the pipe.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    RecordStreamConfig, StateFile, StateFileFormat, StreamEndpoint, WaveformEnvelope,
};
use crust_slink_proto::StreamConfig;
use crustarc::archive::{ArchiveLayout, ArchiveTarget, OverlapFilterConfig};
use crustarc::config::{
    ArchiverRunConfig, DEFAULT_PURGE_INTERVAL_SECS, DEFAULT_RETENTION_DAYS, SyncMode,
};
use crustarc::error::CrustArcError;
use crustarc::stream::{ArchiverSummary, run_archiver};
use tempfile::TempDir;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

const REC: usize = 512;
const STALL_FILE: &str = "2024/XX/STALL/BHZ.D/XX.STALL.00.BHZ.D.2024.167";
const OKAY_FILE: &str = "2024/XX/OKAY/BHZ.D/XX.OKAY.00.BHZ.D.2024.167";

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

fn send(w: &mut ShmRingWriter, seq: u64, sta: &str) {
    let frame = WaveformEnvelope::from_mseed_record(seq, build_ms2(sta, (seq % 60) as u8))
        .unwrap()
        .to_ipc_frame()
        .unwrap();
    w.write_frame(&frame).unwrap();
}

/// A FIFO whose write side blocks until `drain` is called. Dropping it releases nothing: a
/// blocked writer stays blocked, which is what the crash test wants.
struct StalledDisk {
    keeper: File,
    drained: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl StalledDisk {
    fn create(path: &Path) -> Self {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let c = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        // SAFETY: plain libc calls on a path we own; the fd is wrapped in `File` immediately.
        let keeper = unsafe {
            assert_eq!(libc::mkfifo(c.as_ptr(), 0o600), 0, "mkfifo");
            let fd = libc::open(c.as_ptr(), libc::O_RDWR);
            assert!(fd >= 0, "open fifo");
            assert!(libc::fcntl(fd, libc::F_SETPIPE_SZ, 4096) >= 0);
            File::from(OwnedFd::from_raw_fd(fd))
        };
        (&keeper).write_all(&[0u8; 4096]).unwrap(); // pipe now full
        Self {
            keeper,
            drained: Arc::new(AtomicUsize::new(0)),
            stop: Arc::new(AtomicBool::new(false)),
            thread: None,
        }
    }

    /// Start discarding everything written to the FIFO (the disk "recovers").
    fn drain(&mut self) {
        let fd = self.keeper.as_raw_fd();
        // SAFETY: the keeper File outlives the thread (joined in `finish`).
        unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) };
        let mut f = self.keeper.try_clone().unwrap();
        let (n, stop) = (Arc::clone(&self.drained), Arc::clone(&self.stop));
        self.thread = Some(std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while !stop.load(Ordering::Relaxed) {
                match f.read(&mut buf) {
                    Ok(k) if k > 0 => {
                        n.fetch_add(k, Ordering::Relaxed);
                    }
                    _ => std::thread::sleep(Duration::from_millis(5)),
                }
            }
        }));
    }

    fn finish(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
    }
}

fn shm_cfg(
    shm: &Path,
    sds: &Path,
    state: Option<PathBuf>,
    state_interval: u64,
) -> ArchiverRunConfig {
    let mut sc = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm.to_path_buf(),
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
        archives: vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        retention_days: DEFAULT_RETENTION_DAYS,
        purge_interval_secs: DEFAULT_PURGE_INTERVAL_SECS,
        buffer_blocks: 0,
        idle_timeout_secs: 300,
        max_open_files: None,
        queue_records: crustarc::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig::default(),
        state_file: state,
        state_format: StateFileFormat::V2,
        state_interval,
        sync_mode: SyncMode::Strict,
        sync_interval_secs: 0,
        idle_flush_secs: 0,
        verbose: 0,
        print_packets: 0,
        station_tags: BTreeMap::new(),
        default_tags: Vec::new(),
    }
}

fn state_seq(path: &Path, station: &str) -> Option<u64> {
    let (st, _) = StateFile::parse(&fs::read_to_string(path).ok()?);
    st.entries
        .iter()
        .find(|e| e.station_id == station)
        .and_then(|e| e.sequence)
}

async fn wait_for(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(secs);
    while !ok() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Run the archiver off the worker threads, as `run_daemon` does with `block_on`. A wedged write
/// on a worker can leave no thread driving timers, which hangs the test instead of the writer.
fn spawn_archiver(
    rt: &Handle,
    cfg: ArchiverRunConfig,
    shutdown: Arc<Notify>,
) -> JoinHandle<Result<ArchiverSummary, CrustArcError>> {
    let handle = rt.clone();
    rt.spawn_blocking(move || handle.block_on(run_archiver(cfg, None, shutdown)))
}

/// Stall the writer for `stall` while `frames` records arrive at one per `interval` into a ring
/// of `slots`. Returns how many records reached the (recovered) disk.
async fn run_stall(
    slots: u32,
    queue_records: usize,
    frames: u64,
    interval: Duration,
    stall: Duration,
) -> u64 {
    let dir = TempDir::new().unwrap();
    let (shm, sds) = (dir.path().join("a.shm"), dir.path().join("sds"));
    let mut ring = ShmRingWriter::create(&shm, slots, 2048).unwrap();
    let mut disk = StalledDisk::create(&sds.join(STALL_FILE));
    let mut cfg = shm_cfg(&shm, &sds, None, 0);
    cfg.queue_records = queue_records;

    let shutdown = Arc::new(Notify::new());
    let task = spawn_archiver(&Handle::current(), cfg, Arc::clone(&shutdown));
    let started = Instant::now();
    for seq in 0..frames {
        send(&mut ring, seq, "STALL");
        tokio::time::sleep(interval).await;
    }
    tokio::time::sleep(stall.saturating_sub(started.elapsed())).await;
    disk.drain();
    // Give the writer time to catch up, then stop; a lapped ring never delivers the rest.
    let end = Instant::now() + Duration::from_secs(10);
    let want = 4096 + frames as usize * REC;
    while disk.drained.load(Ordering::Relaxed) < want && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.notify_one();
    // The shutdown fsync on a FIFO fails with EINVAL; that is a fixture artifact, not under test.
    let _ = task.await.unwrap();
    disk.finish();
    ((disk.drained.load(Ordering::Relaxed) - 4096) / REC) as u64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_archive_writer_does_not_lap_reader_while_queue_has_room() {
    // 16 slots at one frame per 20 ms hold about 320 ms; the writer is stalled for 2 s.
    let got = run_stall(
        16,
        crustarc::config::DEFAULT_QUEUE_RECORDS,
        60,
        Duration::from_millis(20),
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        got, 60,
        "records lost to a lapped ring while the queue had room"
    );
}

/// Queue of 4 behind a wedged writer: the reader must block (counted, warned), not drop, and the
/// ring (256 slots, bigger than the burst) must still hold everything once the writer recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_queue_blocks_reader_and_recovers_without_loss() {
    let before = crustarc::stream::reader_blocked_total();
    let got = run_stall(
        256,
        4,
        40,
        Duration::from_millis(20),
        Duration::from_millis(2500),
    )
    .await;
    assert_eq!(got, 40, "records dropped on a full queue");
    assert!(
        crustarc::stream::reader_blocked_total() > before,
        "a block longer than the threshold must be counted"
    );
}

/// Timing report, not a gate: `STALL_SECS=30 cargo test -p crustarc --test issue119_decoupling_tests
/// -- --ignored --nocapture`. 100 records/s into a 16-slot ring (160 ms of data) while the writer
/// is wedged. Before #119 the ring laps after 160 ms and everything after is lost without a
/// backfill endpoint; with the queue all records survive as long as the queue has room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn report_reader_progress_during_writer_stall() {
    let stall: u64 = std::env::var("STALL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let frames = stall * 100;
    let t = Instant::now();
    let got = run_stall(
        16,
        crustarc::config::DEFAULT_QUEUE_RECORDS,
        frames,
        Duration::from_millis(10),
        Duration::from_secs(stall),
    )
    .await;
    eprintln!(
        "stall={stall}s ring=160ms offered={frames} recovered={got} lost={} wall={:.1}s",
        frames - got,
        t.elapsed().as_secs_f64()
    );
    assert_eq!(got, frames);
}

/// Strict checkpointing after every record. The writer wedges on the first `STALL` record while
/// the reader keeps going and reads every later `OKAY` record. The state file must still only
/// name what was archived, and a restart from it must leave no gap.
#[test]
fn checkpoint_never_exceeds_archived_records_and_crash_restart_has_no_gap() {
    let dir = TempDir::new().unwrap();
    let (shm, sds) = (dir.path().join("c.shm"), dir.path().join("sds"));
    let state = dir.path().join("c.state");
    let mut ring = ShmRingWriter::create(&shm, 64, 2048).unwrap();
    // seq 0..3 OKAY (archived), 4..9 STALL (writer wedges at 4), 10..19 OKAY (only queued).
    let plan: Vec<(u64, &str)> = (0..20)
        .map(|s| {
            (
                s,
                if (4..10).contains(&s) {
                    "STALL"
                } else {
                    "OKAY"
                },
            )
        })
        .collect();
    let mut _disk = StalledDisk::create(&sds.join(STALL_FILE));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let cfg = shm_cfg(&shm, &sds, Some(state.clone()), 1);
    spawn_archiver(rt.handle(), cfg, Arc::new(Notify::new()));
    for (seq, sta) in &plan {
        send(&mut ring, *seq, sta);
    }
    let okay_len = |p: &Path| fs::metadata(p).map_or(0, |m| m.len());
    let okay = sds.join(OKAY_FILE);
    rt.block_on(wait_for("first 4 OKAY records archived", 10, || {
        okay_len(&okay) == 4 * REC as u64 && state_seq(&state, "XX_OKAY") == Some(3)
    }));
    // Let the reader run ahead of the wedged writer.
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        state_seq(&state, "XX_OKAY"),
        Some(3),
        "checkpoint ran ahead of the archive writer"
    );
    assert_eq!(state_seq(&state, "XX_STALL"), None);

    // Crash: the runtime goes away while the writer is wedged and records 10..19 are queued.
    rt.shutdown_background();
    fs::remove_file(sds.join(STALL_FILE)).unwrap();

    let rt2 = tokio::runtime::Runtime::new().unwrap();
    let shutdown = Arc::new(Notify::new());
    let cfg = shm_cfg(&shm, &sds, Some(state.clone()), 1);
    let task = rt2.spawn(run_archiver(cfg, None, Arc::clone(&shutdown)));
    rt2.block_on(wait_for("restart to archive the rest", 10, || {
        okay_len(&okay) == 14 * REC as u64 && okay_len(&sds.join(STALL_FILE)) == 6 * REC as u64
    }));
    shutdown.notify_one();
    rt2.block_on(task).unwrap().unwrap();
    assert_eq!(
        okay_len(&okay),
        14 * REC as u64,
        "gap or duplicate after restart"
    );
    assert_eq!(state_seq(&state, "XX_OKAY"), Some(19));
}

/// The backfill SHM buffer is bounded by the archive queue depth and a fixed payload cap.
#[test]
fn reader_config_uses_queue_records_for_the_backfill_buffer() {
    let dir = TempDir::new().unwrap();
    let (shm, sds) = (dir.path().join("r.shm"), dir.path().join("sds"));
    let mut cfg = shm_cfg(&shm, &sds, None, 0);
    cfg.queue_records = 7;
    let reader = crustarc::stream::reader_config(&cfg);
    assert_eq!(reader.max_backfill_buffer_records, 7);
    assert_eq!(
        reader.max_backfill_buffer_bytes,
        64 * 1024 * 1024,
        "the payload cap is a fixed constant"
    );

    // The rest of the stream config is preserved.
    assert_eq!(
        reader.shm_poll_interval, cfg.stream_config.shm_poll_interval,
        "reader config must keep the stream settings"
    );
}

/// A minimal gated v4 backfill server: sends every stored record at or above the requested
/// Sequence, waiting on `gate` before `gate_after`.
async fn spawn_backfill_server(
    stored: Vec<(u64, String, Vec<u8>)>,
    gate_after: Option<u64>,
    gate: Arc<Notify>,
) -> (u16, tokio::task::JoinHandle<()>) {
    use crust_slink_proto::{HelloResponse, ServerAction, ServerSession, V4Frame};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let stored = stored.clone();
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_BACK");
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
                                        software: "SeedLink v4.0 (backfill mock)".into(),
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
                                ServerAction::StartTransfer { .. } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    for (seq, sta, raw) in &stored {
                                        if min_seq != crust_slink_proto::SL_ALL_DATA_SEQUENCE
                                            && *seq < min_seq
                                        {
                                            continue;
                                        }
                                        if gate_after == Some(*seq) {
                                            gate.notified().await;
                                        }
                                        let bytes = V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    // END only after the gate, so the episode stays open while
                                    // the writer is stalled.
                                    gate.notified().await;
                                    let _ = tcp.write_all(b"END").await;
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
    (port, handle)
}

fn shm_cfg_with_backfill(
    shm: &Path,
    sds: &Path,
    state: Option<PathBuf>,
    state_interval: u64,
    port: u16,
) -> ArchiverRunConfig {
    let mut cfg = shm_cfg(shm, sds, state, state_interval);
    cfg.stream_config.endpoint = StreamEndpoint::Shm {
        path: shm.to_path_buf(),
        backfill: Some(Box::new(crust_recordstream::SeedLinkEndpoint::plaintext(
            "127.0.0.1",
            port,
        ))),
    };
    cfg
}

/// A stalled writer during a backfill loses nothing: the SHM buffer is bounded by the queue
/// depth (4), so the rest waits in the 256-slot ring until the writer recovers. The backfill
/// hands over at the first buffered Sequence (11), so only 1..=10 come from the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_writer_during_backfill_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let (shm, sds) = (dir.path().join("b.shm"), dir.path().join("sds"));
    let mut ring = ShmRingWriter::create(&shm, 256, 2048).unwrap();
    let mut disk = StalledDisk::create(&sds.join(STALL_FILE));

    // The backfill server holds 1..=20 for XX_BACK and gates after 2.
    let back: Vec<(u64, String, Vec<u8>)> = (1..=20u64)
        .map(|seq| (seq, "XX_BACK".to_string(), build_ms2("BACK", seq as u8)))
        .collect();
    let gate = Arc::new(Notify::new());
    let (port, srv) = spawn_backfill_server(back.clone(), Some(3), Arc::clone(&gate)).await;

    // SHM holds 11..=50 for the stalled station; the checkpoint says 0, so a backfill starts.
    let mut state = StateFile::new(vec![crust_recordstream::StateEntry {
        station_id: "XX_BACK".into(),
        sequence: Some(0),
        timestamp: None,
    }]);
    state.ring_epoch = None;
    let state_path = dir.path().join("b.state");
    state
        .write_atomic(&state_path, StateFileFormat::V2)
        .unwrap();

    // No per-record state save: a strict sync on the FIFO fails with EINVAL, which would end
    // the run before the writer ever recovers.
    let mut cfg = shm_cfg_with_backfill(&shm, &sds, Some(state_path.clone()), 0, port);
    cfg.queue_records = 4;
    let shutdown = Arc::new(Notify::new());
    let task = spawn_archiver(&Handle::current(), cfg, Arc::clone(&shutdown));

    for seq in 11..=50 {
        send(&mut ring, seq, "STALL");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Let the backfill deliver 1..=2, gate, and the buffer fill up to its 4-record bound.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let back_file = sds.join("2024/XX/BACK/BHZ.D/XX.BACK.00.BHZ.D.2024.167");
    // Release the backfill while the disk is still wedged: it reaches 11 and hands over to the
    // buffer, whose first record blocks the writer on the FIFO.
    gate.notify_one();
    wait_for("the backfill to be archived", 10, || {
        back_file_len(&back_file) == 10 * REC as u64
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    disk.drain();
    let end = Instant::now() + Duration::from_secs(20);
    while (disk.drained.load(Ordering::Relaxed) < 4096 + 40 * REC
        || back_file_len(&back_file) < 10 * REC as u64)
        && Instant::now() < end
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.notify_one();
    // The shutdown fsync on a FIFO fails with EINVAL; that is a fixture artifact.
    let _ = task.await.unwrap();
    disk.finish();

    // 4096 bytes were pre-filled in the pipe; the rest is every SHM record 11..=50.
    assert_eq!(
        disk.drained.load(Ordering::Relaxed),
        4096 + 40 * REC,
        "SHM records lost while the writer was stalled"
    );
    assert_eq!(
        back_file_len(&back_file),
        10 * REC as u64,
        "backfill records lost"
    );
    srv.abort();
}

fn back_file_len(p: &Path) -> u64 {
    fs::metadata(p).map_or(0, |m| m.len())
}

/// Crash mid-backfill: the State File names exactly what was archived, and the restart archives
/// every other record exactly once. The first run archives 1..=5, then wedges on the disk (FIFO)
/// with the backfill still open and the SHM frames in its buffer, so the "crash" leaves it stuck
/// and unable to interfere with the restart.
#[test]
fn crash_mid_backfill_restarts_without_a_gap() {
    let dir = TempDir::new().unwrap();
    let (shm, sds) = (dir.path().join("d.shm"), dir.path().join("sds"));
    let state = dir.path().join("d.state");
    let back_file = sds.join("2024/XX/BACK/BHZ.D/XX.BACK.00.BHZ.D.2024.167");
    let mut ring = ShmRingWriter::create(&shm, 256, 2048).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    // The server holds 1..=40, of which 6..=10 belong to the wedged station, and gates before 11.
    let all: Vec<(u64, String, Vec<u8>)> = (1..=40u64)
        .map(|seq| {
            let sta = if (6..=10).contains(&seq) {
                "STALL"
            } else {
                "BACK"
            };
            (seq, format!("XX_{sta}"), build_ms2(sta, seq as u8))
        })
        .collect();
    let gate = Arc::new(Notify::new());
    let (port, srv) = rt.block_on(spawn_backfill_server(
        all.clone(),
        Some(11),
        Arc::clone(&gate),
    ));

    // The ring already holds 21..=40: read while the backfill is pending, they go to the buffer.
    for seq in 21..=40 {
        send(&mut ring, seq, "BACK");
    }
    let mut initial = StateFile::new(vec![crust_recordstream::StateEntry {
        station_id: "XX_BACK".into(),
        sequence: Some(0),
        timestamp: None,
    }]);
    initial.ring_epoch = None;
    initial.write_atomic(&state, StateFileFormat::V2).unwrap();

    let stall_file = sds.join(STALL_FILE);
    let mut _disk = StalledDisk::create(&stall_file);
    let cfg = shm_cfg_with_backfill(&shm, &sds, Some(state.clone()), 1, port);
    spawn_archiver(rt.handle(), cfg, Arc::new(Notify::new()));
    rt.block_on(wait_for("1..=5 archived and checkpointed", 10, || {
        state_seq(&state, "XX_BACK") == Some(5)
    }));
    // Give the reader time to take 6..=10 and buffer the ring's 21..=40.
    std::thread::sleep(Duration::from_millis(800));

    // Crash: the runtime goes away while the writer is wedged on 6. The state file may not name
    // anything the archive does not hold.
    assert_eq!(
        state_seq(&state, "XX_BACK"),
        Some(5),
        "checkpoint ran ahead of the archive writer"
    );
    assert_eq!(state_seq(&state, "XX_STALL"), None);
    assert_eq!(back_file_len(&back_file), 5 * REC as u64);
    rt.shutdown_background();
    fs::remove_file(&stall_file).unwrap();

    // Restart: a fresh server (no gate) and a real SDS directory.
    let gate2 = Arc::new(Notify::new());
    let rt2 = tokio::runtime::Runtime::new().unwrap();
    let (port2, srv2) = rt2.block_on(spawn_backfill_server(all.clone(), None, gate2));
    let cfg2 = shm_cfg_with_backfill(&shm, &sds, Some(state.clone()), 1, port2);
    let shutdown = Arc::new(Notify::new());
    let task = rt2.spawn(run_archiver(cfg2, None, Arc::clone(&shutdown)));
    rt2.block_on(wait_for("restart to archive the rest", 20, || {
        back_file_len(&back_file) == 35 * REC as u64 && back_file_len(&stall_file) == 5 * REC as u64
    }));
    shutdown.notify_one();
    rt2.block_on(task).unwrap().unwrap();
    assert_eq!(
        (back_file_len(&back_file), back_file_len(&stall_file)),
        (35 * REC as u64, 5 * REC as u64),
        "gap or duplicate after restart"
    );
    assert_eq!(state_seq(&state, "XX_BACK"), Some(40));
    srv.abort();
    srv2.abort();
}
