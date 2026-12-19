//! Issue #126: `crustarc` must finish a stop inside the Supervisor stop grace.

use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, init_root};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::{ControlRequest, send_control_request};
use crustarc::archive::{ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig};
use tempfile::TempDir;

fn build_ms2(sta: &str) -> Vec<u8> {
    let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 0, 0, 1, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

const FILES: usize = 256;
const WANT_IN_FLIGHT: usize = 64;

fn dirty_set(dir: &TempDir) -> ArchiveSet {
    let mut set = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: dir.path().to_string_lossy().into_owned(),
            retention_days: None,
        }],
        10,
        300,
        OverlapFilterConfig::default(),
    );
    for i in 0..FILES {
        assert!(set.archive_record(&build_ms2(&format!("S{i:03}"))).unwrap());
    }
    set
}

/// Counts the syncs in flight and blocks the caller until `WANT_IN_FLIGHT` others are in flight
/// (or `deadline`), so a serial caller cannot reach it. Returns the peak seen.
struct Rendezvous {
    waiting: Mutex<usize>,
    arrived: Condvar,
    peak: Mutex<usize>,
    deadline: Instant,
}

impl Rendezvous {
    fn new() -> Self {
        Self {
            waiting: Mutex::new(0),
            arrived: Condvar::new(),
            peak: Mutex::new(0),
            deadline: Instant::now() + Duration::from_secs(5),
        }
    }

    fn sync(&self) {
        let mut n = self.waiting.lock().unwrap();
        *n += 1;
        {
            let mut p = self.peak.lock().unwrap();
            *p = (*p).max(*n);
        }
        self.arrived.notify_all();
        let left = self.deadline.saturating_duration_since(Instant::now());
        let (mut n, _) = self
            .arrived
            .wait_timeout_while(n, left, |_| *self.peak.lock().unwrap() < WANT_IN_FLIGHT)
            .unwrap();
        *n -= 1;
    }

    fn peak(&self) -> usize {
        *self.peak.lock().unwrap()
    }
}

/// On a busy disk a serial `fdatasync` loop waits for one journal commit per file, so a checkpoint
/// or final flush of ~2,900 files outlives the grace. Once stopping, files must sync together to
/// share commits; 16 at a time was measured to be too few. Structural, not timed: the hook runs
/// immediately before each `sync_data`, and blocks until enough other syncs are in flight (or
/// gives up).
#[test]
fn red_dirty_files_are_synced_concurrently() {
    let dir = TempDir::new().unwrap();
    let stop = Arc::new(AtomicBool::new(true));
    let mut set = dirty_set(&dir).with_stop_flag(stop);

    let rendezvous = Rendezvous::new();
    set.flush_all_with_sync_hook(true, |_: &Path| rendezvous.sync())
        .unwrap();

    assert_eq!(set.last_sync_count(), FILES);
    assert_eq!(set.dirty_fd_count(), 0);
    let peak = rendezvous.peak();
    assert!(
        peak >= WANT_IN_FLIGHT,
        "only {peak} file(s) synced at a time, want >= {WANT_IN_FLIGHT}"
    );
}

/// A burst of concurrent `fdatasync`s makes the drive flush take 60-240 ms, and the journal
/// commit then blocks seedcrust's mmapped ring for as long. Between stops a checkpoint must sync
/// one file at a time. The hook holds each sync open so any overlap would be seen.
#[test]
fn red_steady_state_syncs_one_file_at_a_time() {
    let dir = TempDir::new().unwrap();
    let mut set = dirty_set(&dir).with_stop_flag(Arc::new(AtomicBool::new(false)));

    let in_flight = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    set.flush_all_with_sync_hook(true, |_: &Path| {
        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(2));
        in_flight.fetch_sub(1, Ordering::SeqCst);
    })
    .unwrap();

    assert_eq!(set.last_sync_count(), FILES);
    assert_eq!(set.dirty_fd_count(), 0);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

/// A checkpoint already running when the stop arrives must finish its remaining files on the
/// pool, or the stop outlives the grace.
#[test]
fn red_stop_mid_checkpoint_syncs_the_rest_concurrently() {
    const SERIAL_FILES: usize = 10;

    let dir = TempDir::new().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut set = dirty_set(&dir).with_stop_flag(Arc::clone(&stop));

    let calls = AtomicUsize::new(0);
    let in_flight = AtomicUsize::new(0);
    let peak_before_stop = AtomicUsize::new(0);
    let rendezvous = Rendezvous::new();
    set.flush_all_with_sync_hook(true, |_: &Path| {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n <= SERIAL_FILES {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            peak_before_stop.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(2));
            in_flight.fetch_sub(1, Ordering::SeqCst);
            if n == SERIAL_FILES {
                stop.store(true, Ordering::SeqCst);
            }
        } else {
            rendezvous.sync();
        }
    })
    .unwrap();

    assert_eq!(set.last_sync_count(), FILES);
    assert_eq!(set.dirty_fd_count(), 0);
    // Per-file flags cannot see a file synced twice at the serial-to-pool handover.
    assert_eq!(calls.load(Ordering::SeqCst), FILES);
    assert_eq!(peak_before_stop.load(Ordering::SeqCst), 1);
    let peak = rendezvous.peak();
    assert!(
        peak >= WANT_IN_FLIGHT,
        "only {peak} file(s) synced at a time after the stop, want >= {WANT_IN_FLIGHT}"
    );
}

/// `shutdown()` is a stop, but must not leave the set believing it is stopping: a set that keeps
/// running afterwards goes back to one sync at a time and the shared flag stays untouched.
#[test]
fn shutdown_does_not_leave_the_set_in_stopping_mode() {
    let dir = TempDir::new().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut set = dirty_set(&dir).with_stop_flag(Arc::clone(&stop));
    set.shutdown().unwrap();
    assert!(!stop.load(Ordering::SeqCst));

    for i in 0..FILES {
        assert!(set.archive_record(&build_ms2(&format!("S{i:03}"))).unwrap());
    }
    let in_flight = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    set.flush_all_with_sync_hook(true, |_: &Path| {
        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(2));
        in_flight.fetch_sub(1, Ordering::SeqCst);
    })
    .unwrap();
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// With no reachable SeedLink server the initial connect retries forever; SIGTERM must end it.
/// The unfixed daemon never exits, so the 10 s bound (the default grace) is not a tight timing.
#[test]
fn red_sigterm_exits_while_initial_connect_is_retrying() {
    let dir = TempDir::new_in("/tmp").unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();
    // Port 1 refuses; `slink` never looks at a shared-memory ring.
    fs::write(
        root.plugin_override_path("crustarc"),
        "source = \"slink\"\nseedlink_url = \"slink://127.0.0.1:1\"\n",
    )
    .unwrap();

    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_crustarc"))
            .env_remove("RUST_LOG")
            .args(["--daemon", "--root"])
            .arg(dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let sock = root.var_run_dir().join("crustarc.sock");
    let up_by = Instant::now() + Duration::from_secs(20);
    while send_control_request(&sock, "test", &ControlRequest::Health).is_err() {
        assert!(Instant::now() < up_by, "daemon never became healthy");
        std::thread::sleep(Duration::from_millis(25));
    }

    let pid = child.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let stop_by = Instant::now() + Duration::from_secs(10);
    while child.0.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < stop_by,
            "crustarc still running 10 s after SIGTERM while waiting for a SeedLink server"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}
