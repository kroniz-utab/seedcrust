//! Index writes are batched per watcher flush and per sweep chunk (#128).
#![allow(clippy::unwrap_used, clippy::expect_used)]
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crust_fdsnws::config::{ArchiveConfig, FdsnwsConfig, IndexConfig};
use crust_fdsnws::index::watcher::{
    RootWatchRegistration, spawn_availability_indexer_with_root_registration,
};
use crust_fdsnws::index::*;
use crust_fdsnws::runtime::FdsnwsState;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use notify::Watcher;
use tempfile::TempDir;
use tokio::sync::watch;

mod support;
use support::TestDatabase;

/// One 512-byte record of 10 s of `sta` starting `start_secs` into the day.
fn rec(sta: &str, start_secs: u32) -> Vec<u8> {
    let sid = SourceId::from_nslc("IU", sta, "00", "LHZ").unwrap();
    let start = format!(
        "2024-01-01T00:{:02}:{:02}Z",
        start_secs / 60,
        start_secs % 60
    );
    let mut o = PackOptions::new(sid, NsTime::parse_str(&start).unwrap(), 1.0);
    o.encoding = Encoding::Int32;
    o.record_len = 512;
    let s: Vec<i32> = (0..10).collect();
    pack_v2(&o, SampleSlice::I32(&s)).unwrap().0.concat()
}

fn write_day(root: &Path, sta: &str) -> PathBuf {
    let dir = root.join("2024/IU").join(sta).join("LHZ.D");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("IU.{sta}.00.LHZ.D.2024.001"));
    fs::write(&path, rec(sta, 0)).unwrap();
    path
}

fn write_days(root: &Path, n: usize) -> Vec<(String, PathBuf)> {
    (0..n)
        .map(|i| {
            let sta = format!("S{i:04}");
            let path = write_day(root, &sta);
            (sta, path)
        })
        .collect()
}

fn append(path: &Path, bytes: &[u8]) {
    let mut f = OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(bytes).unwrap();
}

/// One flat archive file of `spans` 10 s records 30 s apart: one section, `spans` disjoint spans.
fn write_fragmented(root: &Path, sta: &str, spans: u32) -> PathBuf {
    fs::create_dir_all(root).unwrap();
    let mut bytes = Vec::new();
    for i in 0..spans {
        bytes.extend_from_slice(&rec(sta, i * 30));
    }
    let path = root.join(format!("IU.{sta}.00.LHZ.D.2024.001"));
    fs::write(&path, bytes).unwrap();
    path
}

#[derive(Debug)]
struct Counting {
    checkpoint_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    checkpoint_gate_used: std::sync::atomic::AtomicBool,
    fail_next_batch: std::sync::atomic::AtomicBool,
    defer_replace: std::sync::atomic::AtomicBool,
    deferred_replace: Mutex<Option<(NewArchiveFile, Vec<NewSection>)>>,
    defer_append: std::sync::atomic::AtomicBool,
    deferred_append: Mutex<Option<AppendFileUpdate>>,
    inner: SqlAvailabilityIndexDriver,
    /// `apply_batch` calls.
    batches: AtomicUsize,
    max_batch_writes: AtomicUsize,
    /// Per-file write calls, each its own commit.
    per_file: AtomicUsize,
    /// Planned section and span rows of each `apply_batch` call, in commit order.
    batch_rows: Mutex<Vec<usize>>,
    /// `list_files_for_root` calls: a full-root reconcile makes one.
    lists: AtomicUsize,
    /// `delete_files_not_in` calls, one per completed full-root reconcile.
    sweeps: AtomicUsize,
    sweep_gate: Mutex<Option<(usize, Gate)>>,
    /// Disposable database behind `inner`; declared after it so the driver drops first.
    db: TestDatabase,
}

/// Pair of notifies: (reached, release).
type Gate = Arc<(tokio::sync::Notify, tokio::sync::Notify)>;

impl Counting {
    async fn new() -> Arc<Self> {
        let db = TestDatabase::new().await;
        let inner = db.driver().await;
        Arc::new(Self {
            inner,
            checkpoint_gate: None,
            checkpoint_gate_used: std::sync::atomic::AtomicBool::new(false),
            fail_next_batch: std::sync::atomic::AtomicBool::new(false),
            defer_replace: std::sync::atomic::AtomicBool::new(false),
            deferred_replace: Mutex::new(None),
            defer_append: std::sync::atomic::AtomicBool::new(false),
            deferred_append: Mutex::new(None),
            batches: AtomicUsize::new(0),
            max_batch_writes: AtomicUsize::new(0),
            per_file: AtomicUsize::new(0),
            batch_rows: Mutex::new(Vec::new()),
            lists: AtomicUsize::new(0),
            sweeps: AtomicUsize::new(0),
            sweep_gate: Mutex::new(None),
            db,
        })
    }

    fn backend(&self) -> support::Backend {
        self.db.backend()
    }

    fn reset(&self) {
        for c in [&self.batches, &self.per_file, &self.lists, &self.sweeps] {
            c.store(0, Ordering::SeqCst);
        }
        self.batch_rows.lock().unwrap().clear();
    }
}

/// Planned `sections` plus `spans` rows of one write, the rows a commit inserts.
fn planned_section_and_span_rows(write: &IndexWrite) -> usize {
    match write {
        IndexWrite::Replace(_, sections) => sections.iter().map(|s| 1 + s.spans.len()).sum(),
        IndexWrite::Append(update) => {
            usize::from(update.extend_section.is_some())
                + usize::from(update.extend_span.is_some())
                + update.extra_spans_for_last_section.len()
                + update
                    .new_sections
                    .iter()
                    .map(|s| 1 + s.spans.len())
                    .sum::<usize>()
        }
        IndexWrite::Delete(_) => 0,
    }
}

fn get(c: &AtomicUsize) -> usize {
    c.load(Ordering::SeqCst)
}

struct StopWriterOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for StopWriterOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl AvailabilityIndexDriver for Counting {
    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }
    fn ensure_schema(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        self.inner.ensure_schema()
    }
    fn list_files_for_root(
        &self,
        root_id: i64,
    ) -> BoxFuture<'_, Result<Vec<ArchiveFileRecord>, IndexError>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list_files_for_root(root_id)
    }
    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> BoxFuture<'_, Result<Option<FileIndexState>, IndexError>> {
        self.inner.get_file_state(root_id, rel_path)
    }
    fn replace_file_index(
        &self,
        file: NewArchiveFile,
        sections: Vec<NewSection>,
    ) -> BoxFuture<'_, Result<i64, IndexError>> {
        self.per_file.fetch_add(1, Ordering::SeqCst);
        if self.defer_replace.swap(false, Ordering::SeqCst) {
            *self.deferred_replace.lock().unwrap() = Some((file, sections));
            return Box::pin(async { Ok(-1) });
        }
        self.inner.replace_file_index(file, sections)
    }
    fn append_file_index(&self, update: AppendFileUpdate) -> BoxFuture<'_, Result<(), IndexError>> {
        self.per_file.fetch_add(1, Ordering::SeqCst);
        if self.defer_append.swap(false, Ordering::SeqCst) {
            *self.deferred_append.lock().unwrap() = Some(update);
            return Box::pin(async { Ok(()) });
        }
        self.inner.append_file_index(update)
    }
    fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>> {
        self.per_file.fetch_add(1, Ordering::SeqCst);
        self.inner.delete_file(file_id)
    }
    fn apply_batch(&self, writes: Vec<IndexWrite>) -> BoxFuture<'_, Result<(), IndexError>> {
        self.batches.fetch_add(1, Ordering::SeqCst);
        self.max_batch_writes
            .fetch_max(writes.len(), Ordering::SeqCst);
        self.batch_rows
            .lock()
            .unwrap()
            .push(writes.iter().map(planned_section_and_span_rows).sum());
        if self.fail_next_batch.swap(false, Ordering::SeqCst) {
            return Box::pin(async { Err(IndexError::Sql(sqlx::Error::PoolTimedOut)) });
        }
        self.inner.apply_batch(writes)
    }
    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.inner.delete_files_under(root_id, rel_dir)
    }

    fn delete_files_not_in(
        &self,
        root_id: i64,
        present: &HashSet<String>,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        let call = self.sweeps.fetch_add(1, Ordering::SeqCst) + 1;
        let gate = self.sweep_gate.lock().unwrap().clone();
        let present = present.clone();
        Box::pin(async move {
            if let Some((target, gate)) = gate
                && target == call
            {
                gate.0.notify_one();
                gate.1.notified().await;
            }
            self.inner.delete_files_not_in(root_id, &present).await
        })
    }
    fn delete_roots_not_in(&self, active: &HashSet<i64>) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.inner.delete_roots_not_in(active)
    }
    fn count_spans(&self) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.inner.count_spans()
    }
    fn query_spans(&self, query: &SpanQuery) -> BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>> {
        self.inner.query_spans(query)
    }
    fn query_sections(
        &self,
        query: &SpanQuery,
    ) -> BoxFuture<'_, Result<Vec<SectionWithFile>, IndexError>> {
        self.inner.query_sections(query)
    }
    fn checkpoint(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async {
            if let Some(gate) = &self.checkpoint_gate
                && !self.checkpoint_gate_used.swap(true, Ordering::SeqCst)
            {
                gate.0.notify_one();
                gate.1.notified().await;
            }
            self.inner.checkpoint().await
        })
    }
}

#[tokio::test]
async fn append_during_sweep_is_indexed_by_the_next_sweep_deadline() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    fs::create_dir_all(&root).unwrap();
    let mut hook = Counting::new().await;
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    Arc::get_mut(&mut hook).unwrap().sweep_gate = Mutex::new(Some((2, gate.clone())));
    let cfg = IndexConfig {
        sweep_interval_secs: 2,
        watch_enabled: false,
        ..settings(20, 100)
    };
    let (_reload_tx, shutdown_tx) = spawn(&root, &hook, cfg);

    // The first call reconciles startup. The second is the first scheduled sweep; pausing its
    // final delete step means its scan has already passed the file we are about to append.
    tokio::time::timeout(Duration::from_secs(8), gate.0.notified())
        .await
        .unwrap();
    let path = write_day(&root, "LATE");
    append(&path, &rec("LATE", 30));
    // Pause the next sweep at its delete step too: by then it has committed its scan writes.
    let next = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.sweep_gate.lock().unwrap() = Some((3, next.clone()));
    tokio::time::sleep(Duration::from_millis(2500)).await;
    gate.1.notify_one();

    // The sweep that overran its interval is followed at once, not one interval later.
    assert!(
        wait_until_for(Duration::from_millis(1500), async || get(&hook.lists) >= 3).await,
        "the sweep after an overrun one did not start at once"
    );
    // Its commit is bounded by the database's fsync latency, not by the indexer (seconds on a
    // contended disk), so wait for the sweep itself rather than a wall-clock deadline.
    tokio::time::timeout(Duration::from_secs(60), next.0.notified())
        .await
        .expect("the next sweep did not finish its scan");
    assert_eq!(
        coverage(hook.as_ref(), "LATE").await,
        (2, 20),
        "append made during a sweep was not indexed by the next sweep"
    );
    next.1.notify_one();
    let _ = shutdown_tx.send(true);
}

fn archives(root: &Path) -> Vec<ArchiveConfig> {
    vec![ArchiveConfig {
        name: "a".into(),
        layout: "sds".into(),
        path: root.to_string_lossy().into_owned(),
        template: String::new(),
    }]
}

fn archive(name: &str, root: &Path) -> ArchiveConfig {
    ArchiveConfig {
        name: name.into(),
        layout: "sds".into(),
        path: root.to_string_lossy().into_owned(),
        template: String::new(),
    }
}

/// Index settings for one test. The `database_url` is a placeholder: every test that spawns
/// the indexer overrides it with its fixture's URL, and tests that never connect ignore it.
fn settings(debounce_ms: u64, flush_max_ms: u64) -> IndexConfig {
    IndexConfig {
        database_url: "sqlite::memory:".into(),
        sweep_interval_secs: 3600, // the periodic sweep must not mask the watcher
        watch_debounce_ms: debounce_ms,
        watch_flush_max_ms: flush_max_ms,
        ..IndexConfig::default()
    }
}

fn spawn(
    root: &Path,
    hook: &Arc<Counting>,
    index: IndexConfig,
) -> (watch::Sender<u64>, watch::Sender<bool>) {
    let cfg = FdsnwsConfig {
        archives: archives(root),
        index: hook.db.index_settings(index),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&driver)).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    spawn_availability_indexer("t".into(), None, state, driver, reload_rx, shutdown_rx);
    (reload_tx, shutdown_tx)
}

async fn wait_until(mut done: impl AsyncFnMut() -> bool) -> bool {
    for _ in 0..600 {
        if done().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

async fn wait_until_for(timeout: Duration, mut done: impl AsyncFnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if done().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `(spans, total seconds covered)` of `sta`.
async fn coverage(driver: &dyn AvailabilityIndexDriver, sta: &str) -> (usize, i64) {
    let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
    let mine = spans.iter().filter(|s| s.station == sta);
    let secs = mine
        .clone()
        .map(|s| (s.end_ns - s.start_ns) / 1_000_000_000)
        .sum();
    (mine.count(), secs)
}

/// Stations whose coverage is at least `secs`.
async fn covering(driver: &Counting, secs: i64) -> usize {
    let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
    spans
        .iter()
        .filter(|s| (s.end_ns - s.start_ns) / 1_000_000_000 >= secs)
        .count()
}

/// Write a probe file into the root until the watcher indexes it, so later events are seen; then
/// wait out its flush and zero the counters.
async fn arm_watcher(root: &Path, hook: &Counting) {
    for _ in 0..5 {
        fs::write(root.join("ARMED"), rec("ARMED", 0)).unwrap();
        // Startup registers the watcher before reconciling, so the startup reconcile may index
        // the probe itself. Wait for its sweep before zeroing the counters.
        if wait_until(async || coverage(hook, "ARMED").await.0 == 1 && get(&hook.sweeps) >= 1).await
        {
            tokio::time::sleep(Duration::from_millis(500)).await;
            hook.reset();
            return;
        }
    }
    panic!("watcher never armed");
}

#[tokio::test]
async fn startup_reconciliation_does_not_lose_changes_before_watcher_registration() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let path = write_day(&root, "START");
    let mut hook = Counting::new().await;
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    Arc::get_mut(&mut hook).unwrap().checkpoint_gate = Some(gate.clone());
    let _senders = spawn(&root, &hook, settings(20, 100));

    // Startup has registered the watcher, indexed START and reached its checkpoint, before the
    // event loop starts processing events.
    gate.0.notified().await;
    assert_eq!(coverage(hook.as_ref(), "START").await, (1, 10));
    append(&path, &rec("START", 10));
    gate.1.notify_one();

    // A fresh control file proves the event loop processes events after the checkpoint. Once
    // READY is visible, the append must be visible too: a flush batch commits as one transaction.
    let ready = root.join("READY");
    assert!(
        wait_until(async || {
            fs::write(&ready, rec("READY", 0)).unwrap();
            coverage(hook.as_ref(), "READY").await == (1, 10)
        })
        .await,
        "watcher did not index the post-startup control file"
    );
    assert_eq!(
        coverage(hook.as_ref(), "START").await,
        (1, 20),
        "append accepted during startup checkpoint was lost"
    );
}

#[tokio::test]
async fn first_scan_commits_per_chunk_and_pauses_between_them() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_days(&root, 600);
    let hook = Counting::new().await;
    let started = Instant::now();
    let index = IndexConfig {
        watch_enabled: false,
        batch_max_files: 256,
        scan_pause_ms: 300,
        ..settings(100, 1_000)
    };
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || hook.count_spans().await.unwrap() == 600).await);
    assert_eq!((get(&hook.batches), get(&hook.per_file)), (3, 0));
    // Two full chunks, each followed by a pause, come before the last one.
    assert!(started.elapsed() >= Duration::from_millis(600));
}

#[tokio::test]
async fn fragmented_scan_commits_within_the_section_and_span_cap() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    fs::create_dir_all(&root).unwrap();
    for i in 0..5 {
        write_fragmented(&root, &format!("F{i:04}"), 12);
    }
    let hook = Counting::new().await;
    let index = IndexConfig {
        watch_enabled: false,
        batch_max_sections_and_spans: 26,
        ..settings(100, 1_000)
    };
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || hook.count_spans().await.unwrap() == 60).await);
    // Each file is one section of 12 spans, so 13 planned rows: two fit in 26, the third flushes.
    assert_eq!(
        *hook.batch_rows.lock().unwrap(),
        vec![26, 26, 13],
        "a scan commit exceeded batch_max_sections_and_spans"
    );
    assert_eq!(get(&hook.max_batch_writes), 2);
}

#[tokio::test]
async fn zero_row_cap_keeps_the_file_cap() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    fs::create_dir_all(&root).unwrap();
    for i in 0..5 {
        write_fragmented(&root, &format!("Z{i:04}"), 12);
    }
    let hook = Counting::new().await;
    let index = IndexConfig {
        watch_enabled: false,
        batch_max_files: 2,
        batch_max_sections_and_spans: 0,
        ..settings(100, 1_000)
    };
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || hook.count_spans().await.unwrap() == 60).await);
    assert_eq!(
        *hook.batch_rows.lock().unwrap(),
        vec![26, 26, 13],
        "0 must disable only the row cap"
    );
    assert_eq!(get(&hook.max_batch_writes), 2);
}

#[tokio::test]
async fn a_file_over_the_row_cap_commits_alone_after_the_pending_batch() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_fragmented(&root, "AA", 1);
    write_fragmented(&root, "ZZ", 40);
    let hook = Counting::new().await;
    let index = IndexConfig {
        watch_enabled: false,
        batch_max_sections_and_spans: 10,
        ..settings(100, 1_000)
    };
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || hook.count_spans().await.unwrap() == 41).await);
    assert_eq!(
        *hook.batch_rows.lock().unwrap(),
        vec![2, 41],
        "a file over the row cap did not flush the pending batch first"
    );
    assert_eq!(get(&hook.max_batch_writes), 1);
    // SQLite parity: the oversized singleton committed every planned row and nothing else.
    assert_eq!(
        hook.query_sections(&SpanQuery::default())
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn watcher_flush_commits_once() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let files = write_days(&root, 50);
    let hook = Counting::new().await;
    let _senders = spawn(&root, &hook, settings(400, 20_000));
    arm_watcher(&root, &hook).await;

    for (sta, path) in &files {
        append(path, &rec(sta, 10));
    }
    assert!(wait_until(async || covering(&hook, 20).await == 50).await);
    assert_eq!((get(&hook.batches), get(&hook.per_file)), (1, 0));
}

#[tokio::test]
async fn burst_touching_more_files_than_a_channel_holds_does_not_walk_the_archive() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let files = write_days(&root, 2000);
    let mut hook = Counting::new().await;
    let mut index = settings(400, 20_000);
    index.batch_max_files = 64;
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    Arc::get_mut(&mut hook).unwrap().checkpoint_gate = Some(gate.clone());
    let _senders = spawn(&root, &hook, index);
    // The first checkpoint follows initial reconciliation. Watches are already installed,
    // so releasing it gives the counting driver a deterministic startup readiness barrier.
    gate.0.notified().await;
    gate.1.notify_one();
    arm_watcher(&root, &hook).await;

    for (sta, path) in &files {
        append(path, &rec(sta, 10));
    }
    // This checks batching and recovery without tying the result to disk speed.
    // Server backends commit each batch to durable storage, so allow more time on a shared runner.
    let timeout = Duration::from_secs(if hook.backend().is_sqlite() { 150 } else { 240 });
    assert!(wait_until_for(timeout, async || { covering(&hook, 20).await == 2000 }).await);
    assert_eq!((get(&hook.lists), get(&hook.sweeps)), (0, 0));
    assert!(
        get(&hook.max_batch_writes) <= 64,
        "watcher commit exceeded batch_max_files"
    );
}

#[tokio::test]
async fn transient_watcher_batch_failure_recovers_without_new_events_or_sweep() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let path = write_day(&root, "RETRY");
    let hook = Counting::new().await;
    let _senders = spawn(&root, &hook, settings(25, 100));
    arm_watcher(&root, &hook).await;

    hook.fail_next_batch.store(true, Ordering::SeqCst);
    append(&path, &rec("RETRY", 10));
    assert!(
        wait_until(async || coverage(hook.as_ref(), "RETRY").await == (1, 20)).await,
        "failed watcher batch was not recovered without another event"
    );
    assert_eq!(get(&hook.sweeps), 0, "periodic sweep masked missing retry");
}

#[tokio::test]
async fn recreated_archive_root_is_rewatched_without_a_periodic_sweep() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "SEED");
    let hook = Counting::new().await;
    let index = IndexConfig {
        sweep_interval_secs: 0,
        ..settings(25, 100)
    };
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || coverage(hook.as_ref(), "SEED").await == (1, 10)).await);

    let moved = tmp.path().join("old-arch");
    fs::rename(&root, &moved).unwrap();
    fs::create_dir_all(&root).unwrap();
    let restored = write_day(&root, "RESTO");
    // The recovery reconcile has committed RESTO but its sweep counter is taken only when the
    // sweep starts; wait for it before sampling the baseline.
    assert!(
        wait_until(async || {
            coverage(hook.as_ref(), "RESTO").await == (1, 10) && get(&hook.sweeps) >= 2
        })
        .await,
        "recovery reconcile did not finish after the root was recreated"
    );
    let recovery_sweeps = get(&hook.sweeps);
    assert_eq!(
        recovery_sweeps, 2,
        "expected the startup sweep and exactly one recovery sweep"
    );

    append(&restored, &rec("RESTO", 10));
    assert!(wait_until(async || coverage(hook.as_ref(), "RESTO").await == (1, 20)).await);
    assert_eq!(get(&hook.sweeps), recovery_sweeps);
}

#[tokio::test]
async fn local_watcher_append_is_visible_through_the_span_snapshot_before_refresh_tick() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let path = write_day(&root, "CACHE");
    let hook = Counting::new().await;
    if !hook.backend().is_sqlite() {
        // The span snapshot is served only for SQLite unless `span_cache_external_backends` is on.
        return;
    }
    let cfg = FdsnwsConfig {
        archives: archives(&root),
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs: 0,
            watch_debounce_ms: 25,
            watch_flush_max_ms: 100,
            ..IndexConfig::default()
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&driver)).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "cache-regression".into(),
        None,
        Arc::clone(&state),
        driver.clone(),
        reload_rx,
        shutdown_rx,
    );
    assert!(wait_until(async || coverage(hook.as_ref(), "CACHE").await == (1, 10)).await);
    assert!(
        state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_some()
    );

    append(&path, &rec("CACHE", 10));
    assert!(
        wait_until(async || {
            let snap = state.snapshot();
            let published = snap
                .span_cache
                .as_ref()
                .and_then(|cache| cache.snapshot())
                .is_some_and(|cache| {
                    cache.query(&SpanQuery::default()).iter().any(|span| {
                        span.station == "CACHE" && span.end_ns > span.start_ns + 10_000_000_000
                    })
                });
            published
                && query_spans_cached(&snap, driver.as_ref(), &SpanQuery::default())
                    .await
                    .is_ok_and(|rows| {
                        rows.iter().any(|span| {
                            span.station == "CACHE" && span.end_ns > span.start_ns + 10_000_000_000
                        })
                    })
        })
        .await
    );
    let _ = reload_tx;
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .expect("indexer shutdown timeout")
        .unwrap();
}

#[tokio::test]
async fn repeated_normalized_key_in_one_chunk_does_not_duplicate_gap_spans() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let actual = root.join("a/b.mseed");
    let alias = root.join(r"a\b.mseed");
    fs::create_dir_all(actual.parent().unwrap()).unwrap();
    fs::write(&actual, rec("ALIAS", 0)).unwrap();
    fs::hard_link(&actual, &alias).unwrap();
    let db = TestDatabase::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(db.driver().await);
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root), None);
    reconcile_archive_root(&driver, &roots[0], 3600)
        .await
        .unwrap();
    append(&actual, &rec("ALIAS", 100));
    reconcile_archive_root(&driver, &roots[0], 3600)
        .await
        .unwrap();
    assert_eq!(coverage(driver.as_ref(), "ALIAS").await, (2, 20));
}

#[tokio::test]
async fn watcher_commit_respects_batch_max_files() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let files = write_days(&root, 5);
    let hook = Counting::new().await;
    let mut index = settings(200, 10_000);
    index.batch_max_files = 2;
    let _senders = spawn(&root, &hook, index);
    arm_watcher(&root, &hook).await;
    for (station, path) in &files {
        append(path, &rec(station, 10));
    }
    assert!(wait_until(async || covering(&hook, 20).await == 5).await);
    assert!(
        get(&hook.max_batch_writes) <= 2,
        "watcher commit exceeded batch_max_files"
    );
}

#[tokio::test]
async fn watcher_appends_commit_within_the_section_and_span_cap() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let files = write_days(&root, 5);
    let hook = Counting::new().await;
    let mut index = settings(200, 10_000);
    index.batch_max_sections_and_spans = 5;
    let _senders = spawn(&root, &hook, index);
    arm_watcher(&root, &hook).await;
    // Each append adds one section extension and one disjoint span: two planned rows.
    for (station, path) in &files {
        append(path, &rec(station, 100));
    }
    assert!(
        wait_until(async || {
            for (station, _) in &files {
                if coverage(hook.as_ref(), station).await.1 < 20 {
                    return false;
                }
            }
            true
        })
        .await
    );
    let rows = hook.batch_rows.lock().unwrap().clone();
    assert!(
        rows.iter().all(|rows| *rows <= 5),
        "watcher commit exceeded batch_max_sections_and_spans: {rows:?}"
    );
    assert!(
        rows.len() >= 3,
        "five two-row appends were not split at the row cap: {rows:?}"
    );
    assert!(
        get(&hook.max_batch_writes) <= 2,
        "row cap stopped batching within the file cap"
    );
    assert_eq!(get(&hook.sweeps), 0, "a sweep masked the flush batching");
}

#[tokio::test]
async fn flush_cap_bounds_the_lag_under_continuous_appends() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let path = write_day(&root, "LIVE");
    let hook = Counting::new().await;
    // The appends never pause for the debounce, so only the cap can flush them.
    let _senders = spawn(&root, &hook, settings(5_000, 1_000));
    arm_watcher(&root, &hook).await;

    let started = Instant::now();
    let mut secs = 10;
    while coverage(hook.as_ref(), "LIVE").await.1 < 20 {
        assert!(started.elapsed() < Duration::from_secs(4), "not flushed");
        append(&path, &rec("LIVE", secs));
        secs += 10;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// The full sweep reads file state through the reader pool: run it before the flush's commit and it
// appends the same tail again, duplicating the span after the gap.
#[tokio::test]
async fn flush_commits_before_its_full_sweep() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let path = write_day(&root, "GAP");
    let hook = Counting::new().await;
    let _senders = spawn(&root, &hook, settings(500, 10_000));
    arm_watcher(&root, &hook).await;

    append(&path, &rec("GAP", 100));
    fs::create_dir(root.join("2023")).unwrap(); // a directory event: full sweep, same flush
    assert!(wait_until(async || get(&hook.sweeps) > 0).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(coverage(hook.as_ref(), "GAP").await, (2, 20));
}

#[tokio::test]
async fn rename_populated_ignored_extension_directory_into_root_indexes_children() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "SEEDX");
    let staging = tmp.path().join("staging");
    write_day(&staging, "MOVED");
    let hook = Counting::new().await;
    let mut index = settings(20, 100);
    index.sweep_interval_secs = 0;
    let _senders = spawn(&root, &hook, index);
    assert!(wait_until(async || coverage(hook.as_ref(), "SEEDX").await == (1, 10)).await);

    fs::rename(staging, root.join("incoming.tmp")).unwrap();

    assert!(
        wait_until(async || coverage(hook.as_ref(), "MOVED").await == (1, 10)).await,
        "miniSEED below renamed incoming.tmp directory was not indexed"
    );
}

#[tokio::test]
async fn config_reload_adds_root_while_watcher_queue_is_overflowing() {
    let tmp = TempDir::new().unwrap();
    let root_a = tmp.path().join("a");
    let root_b = tmp.path().join("b");
    write_day(&root_a, "BASE");
    let hook = Counting::new().await;
    let mut index = settings(5_000, 1_000);
    index.watch_queue_capacity = 1;
    let initial = FdsnwsConfig {
        archives: archives(&root_a),
        index: index.clone(),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(initial, Arc::clone(&driver)).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "reload-overflow".into(),
        None,
        Arc::clone(&state),
        driver.clone(),
        reload_rx,
        shutdown_rx,
    );
    assert!(wait_until(async || coverage(hook.as_ref(), "BASE").await == (1, 10)).await);
    let keep_writing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let _stop_writer_on_drop = StopWriterOnDrop(keep_writing.clone());
    let writer_flag = keep_writing.clone();
    let writer_root = root_a.clone();
    let writer = tokio::task::spawn_blocking(move || {
        let mut i = 0u64;
        while writer_flag.load(Ordering::SeqCst) {
            let _ = fs::write(
                writer_root.join(format!("noise-{}", i % 8)),
                i.to_le_bytes(),
            );
            i += 1;
        }
    });
    assert!(
        wait_until(async || get(&hook.sweeps) >= 3).await,
        "noise did not trigger watcher recovery before reload"
    );
    write_day(&root_b, "RLOAD");
    let updated = FdsnwsConfig {
        archives: archives(&root_b),
        index,
        ..Default::default()
    };
    state.update_config(updated).unwrap();
    let _ = reload_tx.send(1);
    let reloaded_while_overflowing = wait_until_for(Duration::from_secs(10), async || {
        coverage(hook.as_ref(), "RLOAD").await == (1, 10)
    })
    .await;
    keep_writing.store(false, Ordering::SeqCst);
    writer.await.unwrap();
    drop(_stop_writer_on_drop);
    assert!(
        reloaded_while_overflowing,
        "root added by reload was not watched while the old queue overflowed"
    );
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .expect("indexer shutdown timeout")
        .unwrap();
}

#[tokio::test]
async fn removal_is_visible_during_continuous_appends() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let remove_path = write_day(&root, "PURGE");
    let append_path = write_day(&root, "NOISE");
    let hook = Counting::new().await;
    let _senders = spawn(&root, &hook, settings(5_000, 30_000));
    arm_watcher(&root, &hook).await;
    assert!(wait_until(async || coverage(hook.as_ref(), "PURGE").await == (1, 10)).await);

    let keep_appending = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let append_flag = keep_appending.clone();
    let appender = tokio::task::spawn_blocking(move || {
        let mut secs = 10u32;
        while append_flag.load(Ordering::SeqCst) {
            append(&append_path, &rec("NOISE", secs));
            secs += 10;
            std::thread::sleep(Duration::from_millis(250));
        }
    });
    fs::remove_file(remove_path).unwrap();
    let removed = wait_until_for(Duration::from_secs(1), async || {
        coverage(hook.as_ref(), "PURGE").await == (0, 0)
    })
    .await;
    keep_appending.store(false, Ordering::SeqCst);
    appender.await.unwrap();
    assert!(
        removed,
        "purged rows did not disappear within 30 s flush window"
    );
}

/// One-shot seam for the vanished-child race. The first root registration walks the directories
/// itself, as `notify` does internally, and removes `doomed` once the children that sort before it
/// are watched, so `notify` reports the genuine `PathNotFound` mid-walk. Every later call,
/// including the watcher retry, takes the production recursive registration.
struct RegistrationRace {
    doomed: PathBuf,
    calls: AtomicUsize,
    registered: AtomicUsize,
    /// `notify::ErrorKind` is not comparable, so the test records the one kind it must see.
    path_not_found: std::sync::atomic::AtomicBool,
}

impl RegistrationRace {
    fn new(doomed: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            doomed,
            calls: AtomicUsize::new(0),
            registered: AtomicUsize::new(0),
            path_not_found: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn registration(self: &Arc<Self>) -> RootWatchRegistration {
        let race = Arc::clone(self);
        Arc::new(
            move |watcher: &mut notify::RecommendedWatcher, root: &Path| {
                if race.calls.fetch_add(1, Ordering::SeqCst) > 0 {
                    return watcher.watch(root, notify::RecursiveMode::Recursive);
                }
                for dir in sorted_dirs(root) {
                    if dir == race.doomed {
                        fs::remove_dir_all(&race.doomed).unwrap();
                        let result =
                            watcher.watch(&race.doomed, notify::RecursiveMode::NonRecursive);
                        race.path_not_found.store(
                            result.as_ref().is_err_and(|err| {
                                matches!(&err.kind, notify::ErrorKind::PathNotFound)
                            }),
                            Ordering::SeqCst,
                        );
                        return result;
                    }
                    watcher.watch(&dir, notify::RecursiveMode::NonRecursive)?;
                    race.registered.fetch_add(1, Ordering::SeqCst);
                }
                panic!(
                    "doomed directory '{}' was not in the root walk",
                    race.doomed.display()
                );
            },
        )
    }
}

/// The root and every directory below it, sorted so the doomed child deterministically precedes
/// the child that survives.
fn sorted_dirs(root: &Path) -> Vec<PathBuf> {
    let mut dirs = vec![root.to_path_buf()];
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(path.clone());
                stack.push(path);
            }
        }
    }
    dirs.sort();
    dirs
}

// A child that vanishes while `notify` walks the root makes the recursive registration fail with
// PathNotFound after some children are already watched. The watcher retry must register the root
// again, so an append under a child the failed walk never reached is indexed without a periodic
// sweep and without creating a directory that would force a root sweep.
#[tokio::test]
async fn path_not_found_during_recursive_registration_keeps_root_watched() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let survivor = write_day(&root, "SURV");
    let doomed = root.join("2024/IU/AAA");
    fs::create_dir_all(doomed.join("LHZ.D")).unwrap();
    let hook = Counting::new().await;
    let race = RegistrationRace::new(doomed);
    let cfg = FdsnwsConfig {
        archives: archives(&root),
        index: settings(20, 100), // the periodic sweep is an hour away
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&driver)).unwrap();
    let (_reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer_with_root_registration(
        "registration-race".into(),
        None,
        state,
        driver,
        reload_rx,
        shutdown_rx,
        race.registration(),
    );

    // Startup reconciliation indexes SURV, then the retry re-registers the root and catches up.
    assert!(
        wait_until(async || get(&hook.sweeps) >= 2).await,
        "the failed root registration was not retried"
    );
    assert!(
        race.path_not_found.load(Ordering::SeqCst),
        "registration did not fail with PathNotFound"
    );
    assert!(
        race.registered.load(Ordering::SeqCst) > 0,
        "no child was registered before the failure"
    );
    assert!(
        race.calls.load(Ordering::SeqCst) >= 2,
        "the retry did not call the registration again"
    );
    assert_eq!(
        get(&hook.lists),
        2,
        "the root was reconciled by a recovery, not by the watch retry"
    );
    assert_eq!(coverage(hook.as_ref(), "SURV").await, (1, 10));
    let sweeps_before = get(&hook.sweeps);

    append(&survivor, &rec("SURV", 10)); // contiguous: extends the one span to 20 s

    let indexed = wait_until_for(Duration::from_secs(2), async || {
        coverage(hook.as_ref(), "SURV").await == (1, 20)
    })
    .await;
    assert!(
        indexed,
        "an append under the surviving child was not watched after the retry"
    );
    assert_eq!(
        get(&hook.sweeps),
        sweeps_before,
        "a later sweep indexed the append instead of the watch"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .expect("indexer shutdown timeout")
        .unwrap();
}

#[tokio::test]
async fn stale_full_replacement_preserves_the_newer_index() {
    let tmp = TempDir::new().unwrap();
    let root_path = tmp.path().join("arch");
    let path = write_day(&root_path, "ORIG");
    let hook = Counting::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root_path), None);
    let root = &roots[0];
    index_single_file(&driver, root, &path, 3600).await.unwrap();

    let old_candidate = tmp.path().join("old-candidate");
    fs::write(&old_candidate, rec("OLDER", 0)).unwrap();
    fs::rename(&old_candidate, &path).unwrap();
    hook.defer_replace.store(true, Ordering::SeqCst);
    index_single_file(&driver, root, &path, 3600).await.unwrap();
    let stale = hook.deferred_replace.lock().unwrap().take().unwrap();

    let new_candidate = tmp.path().join("new-candidate");
    fs::write(&new_candidate, rec("NEWER", 0)).unwrap();
    fs::rename(&new_candidate, &path).unwrap();
    index_single_file(&driver, root, &path, 3600).await.unwrap();
    assert!(matches!(
        hook.inner.replace_file_index(stale.0, stale.1).await,
        Err(IndexError::StaleBase)
    ));

    assert_eq!(
        coverage(driver.as_ref(), "NEWER").await,
        (1, 10),
        "stale full replacement overwrote a newer committed row"
    );
    assert_eq!(coverage(driver.as_ref(), "OLDER").await, (0, 0));
}

#[tokio::test]
async fn stale_append_is_rejected_without_mutation_and_replans_after_constraint_failure() {
    let tmp = TempDir::new().unwrap();
    let root_path = tmp.path().join("arch");
    let path = write_day(&root_path, "APPND");
    let hook = Counting::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root_path), None);
    let root = &roots[0];
    index_single_file(&driver, root, &path, 3600).await.unwrap();

    append(&path, &rec("APPND", 10));
    hook.defer_append.store(true, Ordering::SeqCst);
    index_single_file(&driver, root, &path, 3600).await.unwrap();
    let first_plan = hook.deferred_append.lock().unwrap().take().unwrap();
    hook.inner
        .append_file_index(first_plan.clone())
        .await
        .unwrap();
    let committed = hook
        .inner
        .get_file_state(
            root.root_id,
            "2024/IU/APPND/LHZ.D/IU.APPND.00.LHZ.D.2024.001",
        )
        .await
        .unwrap()
        .unwrap();
    let stale_result = hook.inner.append_file_index(first_plan).await;
    assert!(
        matches!(stale_result, Err(IndexError::StaleBase)),
        "same-offset append plan must be rejected"
    );
    let unchanged = hook
        .inner
        .get_file_state(
            root.root_id,
            "2024/IU/APPND/LHZ.D/IU.APPND.00.LHZ.D.2024.001",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        unchanged, committed,
        "rejected append changed file metadata or section offsets"
    );
    assert_eq!(
        coverage(driver.as_ref(), "APPND").await,
        (1, 20),
        "stale append duplicated a span"
    );

    append(&path, &rec("APPND", 20));
    hook.defer_append.store(true, Ordering::SeqCst);
    index_single_file(&driver, root, &path, 3600).await.unwrap();
    let valid = hook.deferred_append.lock().unwrap().take().unwrap();
    if hook.backend().is_sqlite() {
        // SQLite stores NaN as NULL, violating the section sample_rate constraint; PostgreSQL
        // accepts NaN in a float8 column, so the injected failure stays a SQLite probe.
        let mut invalid = valid.clone();
        invalid.extra_spans_for_last_section.push(NewSpan {
            network: "IU".into(),
            station: "FAIL".into(),
            location: "00".into(),
            channel: "LHZ".into(),
            quality: "D".into(),
            sample_rate: f64::NAN,
            start_ns: 1,
            end_ns: 2,
            updated_ns: 1,
        });
        assert!(
            hook.inner.append_file_index(invalid).await.is_err(),
            "injected SQLite constraint failure was expected"
        );
        let after_failure = hook
            .inner
            .get_file_state(
                root.root_id,
                "2024/IU/APPND/LHZ.D/IU.APPND.00.LHZ.D.2024.001",
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after_failure, unchanged,
            "failed append changed file metadata or byte offsets"
        );
    }
    index_single_file(&driver, root, &path, 3600).await.unwrap();
    assert_eq!(
        coverage(driver.as_ref(), "APPND").await,
        (1, 30),
        "a fresh append plan did not succeed"
    );
}

#[tokio::test]
async fn replacement_base_from_another_path_is_rejected_without_deleting_original() {
    let tmp = TempDir::new().unwrap();
    let root_path = tmp.path().join("arch");
    let path_a = write_day(&root_path, "ROWA");
    let hook = Counting::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root_path), None);
    let root_id = roots[0].root_id;
    index_single_file(&driver, &roots[0], &path_a, 3600)
        .await
        .unwrap();
    let row_a = hook
        .inner
        .get_file_state(root_id, "2024/IU/ROWA/LHZ.D/IU.ROWA.00.LHZ.D.2024.001")
        .await
        .unwrap()
        .unwrap();
    let path_b = root_path.join("2024/IU/ROWB/LHZ.D/IU.ROWB.00.LHZ.D.2024.001");
    fs::create_dir_all(path_b.parent().unwrap()).unwrap();
    fs::write(&path_b, rec("ROWB", 0)).unwrap();
    let meta = fs::metadata(&path_b).unwrap();
    let target = NewArchiveFile {
        root_id,
        rel_path: "2024/IU/ROWB/LHZ.D/IU.ROWB.00.LHZ.D.2024.001".into(),
        size_bytes: meta.len() as i64,
        mtime_ns: row_a.file.mtime_ns,
        inode: meta.ino() as i64,
        scanned_ns: row_a.file.scanned_ns,
        replaces: ExpectedRow::Base {
            file_id: row_a.file.file_id,
            size_bytes: row_a.file.size_bytes,
            mtime_ns: row_a.file.mtime_ns,
            inode: row_a.file.inode,
        },
    };
    let result = hook.inner.replace_file_index(target, Vec::new());
    assert!(
        matches!(result.await, Err(IndexError::StaleBase)),
        "path-mismatched replacement must be rejected"
    );
    assert_eq!(
        coverage(driver.as_ref(), "ROWA").await,
        (1, 10),
        "rejected replacement deleted row A"
    );
}

#[tokio::test]
async fn unreadable_first_root_does_not_block_catchup_in_second_root() {
    if std::process::Command::new("id")
        .arg("-u")
        .output()
        .unwrap()
        .stdout
        == b"0\n"
    {
        return;
    }
    let tmp = TempDir::new().unwrap();
    let first = tmp.path().join("first");
    let second = tmp.path().join("second");
    let staging = tmp.path().join("staging");
    fs::create_dir_all(&first).unwrap();
    fs::create_dir_all(&second).unwrap();
    fs::set_permissions(&first, fs::Permissions::from_mode(0o000)).unwrap();
    let hook = Counting::new().await;
    let cfg = FdsnwsConfig {
        archives: vec![archive("a", &first), archive("b", &second)],
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs: 3600,
            ..settings(20, 100)
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, driver.clone()).unwrap();
    let (_, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "two-roots".into(),
        None,
        state,
        driver,
        reload_rx,
        shutdown_rx,
    );
    write_day(&staging, "CATCH");
    fs::rename(staging.join("2024"), second.join("2024")).unwrap();
    let indexed = wait_until_for(Duration::from_secs(4), async || {
        coverage(hook.as_ref(), "CATCH").await == (1, 10)
    })
    .await;
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .unwrap()
        .unwrap();
    fs::set_permissions(&first, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        indexed,
        "healthy second root was not caught up while first root recovery failed"
    );
}

#[tokio::test]
async fn batched_and_per_file_writes_index_identically() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let grown = write_day(&root, "GROWN");
    let gapped = write_day(&root, "GAP");
    let shrunk = write_day(&root, "SHRNK");
    append(&shrunk, &rec("SHRNK", 10));
    let deleted = write_day(&root, "DEL");

    // Per-file: a driver that keeps the trait's default `apply_batch`.
    let per_file: Arc<dyn AvailabilityIndexDriver> = Arc::new(PerFile(Counting::new().await));
    // Batched: the SQL backend's own `apply_batch`, on a second isolated database.
    let batched_db = TestDatabase::new().await;
    let batched: Arc<dyn AvailabilityIndexDriver> = Arc::new(batched_db.driver().await);
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root), None);
    let both = [&per_file, &batched];
    for driver in both {
        reconcile_archive_root(driver, &roots[0], 3600)
            .await
            .unwrap();
    }
    append(&grown, &rec("GROWN", 10));
    append(&gapped, &rec("GAP", 100));
    fs::write(&shrunk, rec("SHRNK", 0)).unwrap();
    fs::remove_file(deleted).unwrap();
    write_day(&root, "NEW");
    for driver in both {
        reconcile_archive_root(driver, &roots[0], 3600)
            .await
            .unwrap();
    }

    let q = SpanQuery::default();
    let spans = batched.query_spans(&q).await.unwrap();
    assert_eq!(spans.len(), 5);
    assert_eq!(per_file.query_spans(&q).await.unwrap(), spans);
    // `scanned_ns` lives on the file row, so sections compare in full.
    assert_eq!(
        per_file.query_sections(&q).await.unwrap(),
        batched.query_sections(&q).await.unwrap()
    );
}

/// `Counting` without its `apply_batch`, i.e. the trait's default per-file `apply_batch`.
#[derive(Debug)]
struct PerFile(Arc<Counting>);

impl AvailabilityIndexDriver for PerFile {
    fn backend_name(&self) -> &'static str {
        self.0.backend_name()
    }
    fn ensure_schema(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        self.0.ensure_schema()
    }
    fn list_files_for_root(
        &self,
        root_id: i64,
    ) -> BoxFuture<'_, Result<Vec<ArchiveFileRecord>, IndexError>> {
        self.0.list_files_for_root(root_id)
    }
    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> BoxFuture<'_, Result<Option<FileIndexState>, IndexError>> {
        self.0.get_file_state(root_id, rel_path)
    }
    fn replace_file_index(
        &self,
        file: NewArchiveFile,
        sections: Vec<NewSection>,
    ) -> BoxFuture<'_, Result<i64, IndexError>> {
        self.0.replace_file_index(file, sections)
    }
    fn append_file_index(&self, update: AppendFileUpdate) -> BoxFuture<'_, Result<(), IndexError>> {
        self.0.append_file_index(update)
    }
    fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>> {
        self.0.delete_file(file_id)
    }
    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.0.delete_files_under(root_id, rel_dir)
    }

    fn delete_files_not_in(
        &self,
        root_id: i64,
        present: &HashSet<String>,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.0.delete_files_not_in(root_id, present)
    }
    fn delete_roots_not_in(&self, active: &HashSet<i64>) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.0.delete_roots_not_in(active)
    }
    fn count_spans(&self) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.0.count_spans()
    }
    fn query_spans(&self, query: &SpanQuery) -> BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>> {
        self.0.query_spans(query)
    }
    fn query_sections(
        &self,
        query: &SpanQuery,
    ) -> BoxFuture<'_, Result<Vec<SectionWithFile>, IndexError>> {
        self.0.query_sections(query)
    }
    fn checkpoint(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        self.0.checkpoint()
    }
}

#[tokio::test]
async fn a_failing_write_does_not_lose_the_rest_of_the_batch() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    let file = |rel: &str| {
        IndexWrite::Replace(
            NewArchiveFile {
                root_id: 1,
                rel_path: rel.into(),
                size_bytes: 512,
                mtime_ns: 1,
                inode: 1,
                scanned_ns: 1,
                replaces: ExpectedRow::Any,
            },
            Vec::new(),
        )
    };
    driver.apply_batch(vec![file("base")]).await.unwrap();
    let base = driver
        .get_file_state(1, "base")
        .await
        .unwrap()
        .unwrap()
        .file;
    // A stale append: its base no longer matches, so it fails after the surrounding writes.
    let invalid = IndexWrite::Append(AppendFileUpdate {
        file_id: base.file_id,
        previous_size_bytes: base.size_bytes + 1,
        previous_mtime_ns: base.mtime_ns,
        previous_inode: base.inode,
        size_bytes: 1024,
        mtime_ns: 1,
        scanned_ns: 1,
        extend_section: None,
        extend_span: None,
        extra_spans_for_last_section: Vec::new(),
        new_sections: Vec::new(),
    });
    let err = driver
        .apply_batch(vec![file("a"), invalid, file("b")])
        .await
        .expect_err("stale append");
    assert!(
        matches!(&err, IndexError::FailedWrites(failed) if failed.len() == 1 && failed[0].0 == 1),
        "unexpected batch error: {err:?}"
    );
    assert_eq!(driver.list_files_for_root(1).await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_stale_absent_replacement_does_not_lose_the_rest_of_the_batch() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    let replace = |rel: &str, replaces: ExpectedRow| {
        IndexWrite::Replace(
            NewArchiveFile {
                root_id: 1,
                rel_path: rel.into(),
                size_bytes: 512,
                mtime_ns: 1,
                inode: 1,
                scanned_ns: 1,
                replaces,
            },
            Vec::new(),
        )
    };
    driver
        .apply_batch(vec![replace("base", ExpectedRow::Any)])
        .await
        .unwrap();
    // `base` is occupied, so its Absent guard fails on the unique key. Whether the savepoint or
    // the per-write fallback handles it, only position 1 may be reported and nothing else lost.
    let err = driver
        .apply_batch(vec![
            replace("a", ExpectedRow::Absent),
            replace("base", ExpectedRow::Absent),
            replace("b", ExpectedRow::Absent),
        ])
        .await
        .expect_err("occupied path");
    assert!(
        matches!(
            &err,
            IndexError::FailedWrites(failed)
                if failed.len() == 1
                    && failed[0].0 == 1
                    && matches!(failed[0].1, IndexError::StaleBase)
        ),
        "unexpected batch error: {err:?}"
    );
    let mut paths: Vec<String> = driver
        .list_files_for_root(1)
        .await
        .unwrap()
        .into_iter()
        .map(|file| file.rel_path)
        .collect();
    paths.sort();
    assert_eq!(paths, ["a", "b", "base"]);
}

#[tokio::test]
async fn an_unreadable_file_does_not_discard_the_chunk_planned_before_it() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "A");
    let locked = write_day(&root, "B");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&locked).is_ok() {
        return; // running as root: permissions are ignored
    }
    let db = TestDatabase::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(db.driver().await);
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root), None);
    reconcile_archive_root(&driver, &roots[0], 3600)
        .await
        .expect_err("EACCES");
    assert_eq!(driver.count_spans().await.unwrap(), 1);
}

fn archive_file(root_id: i64, rel_path: &str) -> NewArchiveFile {
    NewArchiveFile {
        root_id,
        rel_path: rel_path.into(),
        size_bytes: 1,
        mtime_ns: 1,
        inode: 1,
        scanned_ns: 1,
        replaces: ExpectedRow::Absent,
    }
}

/// Shared `ExpectedRow` contract: a guard that no longer holds rejects the write untouched,
/// and a guard planned from the committed row accepts it.
#[tokio::test]
async fn expected_row_guards_reject_stale_plans_and_accept_current_ones() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    driver
        .replace_file_index(archive_file(1, "guard/base"), Vec::new())
        .await
        .unwrap();
    let base = driver
        .get_file_state(1, "guard/base")
        .await
        .unwrap()
        .unwrap()
        .file;

    // `Absent` against an existing row is rejected by the unique key on every backend.
    let mut occupied = archive_file(1, "guard/base");
    occupied.replaces = ExpectedRow::Absent;
    assert!(
        matches!(
            driver.replace_file_index(occupied, Vec::new()).await,
            Err(IndexError::StaleBase)
        ),
        "Absent guard accepted an occupied path"
    );

    // `Base` with any mismatched field is rejected without deleting the row.
    for stale in [
        ExpectedRow::Base {
            file_id: base.file_id,
            size_bytes: base.size_bytes + 1,
            mtime_ns: base.mtime_ns,
            inode: base.inode,
        },
        ExpectedRow::Base {
            file_id: base.file_id + 1,
            size_bytes: base.size_bytes,
            mtime_ns: base.mtime_ns,
            inode: base.inode,
        },
    ] {
        let mut target = archive_file(1, "guard/base");
        target.replaces = stale;
        assert!(
            matches!(
                driver.replace_file_index(target, Vec::new()).await,
                Err(IndexError::StaleBase)
            ),
            "stale Base guard was accepted"
        );
    }
    assert_eq!(
        driver
            .get_file_state(1, "guard/base")
            .await
            .unwrap()
            .map(|state| state.file),
        Some(base.clone()),
        "a rejected guard deleted the row"
    );

    // The current guard accepts the replacement.
    let mut current = archive_file(1, "guard/base");
    current.replaces = ExpectedRow::Base {
        file_id: base.file_id,
        size_bytes: base.size_bytes,
        mtime_ns: base.mtime_ns,
        inode: base.inode,
    };
    driver
        .replace_file_index(current, Vec::new())
        .await
        .unwrap();
    assert_eq!(driver.list_files_for_root(1).await.unwrap().len(), 1);
}

/// Shared prefix-delete contract: only descendants of the directory go, in byte order, for
/// this root only, and the returned count is the number of deleted rows.
#[tokio::test]
async fn prefix_delete_removes_only_descendants_of_this_root_and_returns_their_count() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    // SQLite compares these case-sensitively; MySQL and MariaDB default to a
    // case-insensitive collation, so every path here is distinct beyond case too.
    let below = ["held/x/f", "held/sub/ff", "held/\u{10FFFF}"];
    let kept = [
        "held",        // the directory row itself is not below "held/"
        "held0/f",     // byte order: '0' sorts after the '/'
        "held-away/f", // a sibling sharing the "held" prefix
        "elsewhere/held/f",
    ];
    for rel in below.iter().chain(kept.iter()) {
        driver
            .replace_file_index(archive_file(1, rel), Vec::new())
            .await
            .unwrap();
    }
    // Same paths under another root must survive.
    for rel in below {
        driver
            .replace_file_index(archive_file(2, rel), Vec::new())
            .await
            .unwrap();
    }

    assert_eq!(driver.delete_files_under(1, "held").await.unwrap(), 3);
    let mut left: Vec<String> = driver
        .list_files_for_root(1)
        .await
        .unwrap()
        .into_iter()
        .map(|file| file.rel_path)
        .collect();
    left.sort();
    let mut expected: Vec<String> = kept.iter().map(|rel| (*rel).to_string()).collect();
    expected.sort();
    assert_eq!(left, expected);
    assert_eq!(
        driver.list_files_for_root(2).await.unwrap().len(),
        3,
        "another root's descendants were deleted"
    );
    // Nothing below the directory remains, so a second delete returns zero.
    assert_eq!(driver.delete_files_under(1, "held").await.unwrap(), 0);
}

/// LIKE metacharacters and case in directory names must neither over- nor under-delete:
/// MySQL prefilters with an escaped LIKE, which must stay a superset of the byte-exact range.
#[tokio::test]
async fn prefix_delete_treats_like_metacharacters_and_case_literally() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    let below = ["a_b/f", "a%b/f", "a\\b/f", "a|b/f", "a_b/Sub/g"];
    let kept = [
        "axb/f", "aXXb/f", "a_bc/f", "a_b0/f", "a%bc/f", "Z_b/f", "a/b/f", "a|bc/f",
    ];
    for rel in below.iter().chain(kept.iter()) {
        driver
            .replace_file_index(archive_file(1, rel), Vec::new())
            .await
            .unwrap();
    }
    // Each directory name deletes exactly its own descendants, in turn; `z_b` differs from
    // `Z_b` only by case, which a case-insensitive collation would not see.
    for (dir, count) in [("a_b", 2), ("a%b", 1), ("a\\b", 1), ("a|b", 1), ("z_b", 0)] {
        assert_eq!(
            driver.delete_files_under(1, dir).await.unwrap(),
            count,
            "{dir}"
        );
    }
    let mut left: Vec<String> = driver
        .list_files_for_root(1)
        .await
        .unwrap()
        .into_iter()
        .map(|file| file.rel_path)
        .collect();
    left.sort();
    let mut expected: Vec<String> = kept.iter().map(|rel| (*rel).to_string()).collect();
    expected.sort();
    assert_eq!(left, expected);
}

/// Shared root-scoped delete contract: `delete_roots_not_in` removes every file of an
/// inactive root, and an empty active set removes all rows of the index.
#[tokio::test]
async fn root_delete_removes_only_inactive_roots_and_an_empty_set_clears_the_index() {
    let db = TestDatabase::new().await;
    let driver = db.driver().await;
    for rel in ["a/1", "a/2"] {
        driver
            .replace_file_index(archive_file(1, rel), Vec::new())
            .await
            .unwrap();
    }
    for rel in ["b/1", "b/2", "b/3"] {
        driver
            .replace_file_index(archive_file(2, rel), Vec::new())
            .await
            .unwrap();
    }

    assert_eq!(
        driver
            .delete_roots_not_in(&HashSet::from([1]))
            .await
            .unwrap(),
        3
    );
    assert_eq!(driver.list_files_for_root(1).await.unwrap().len(), 2);
    assert!(driver.list_files_for_root(2).await.unwrap().is_empty());

    assert_eq!(
        driver.delete_roots_not_in(&HashSet::new()).await.unwrap(),
        2
    );
    assert!(driver.list_files_for_root(1).await.unwrap().is_empty());
    assert_eq!(driver.count_spans().await.unwrap(), 0);
}

#[test]
fn zero_batching_settings_are_rejected() {
    for index in [
        IndexConfig {
            watch_debounce_ms: 0,
            ..IndexConfig::default()
        },
        IndexConfig {
            watch_flush_max_ms: 0,
            ..IndexConfig::default()
        },
        IndexConfig {
            batch_max_files: 0,
            ..IndexConfig::default()
        },
        IndexConfig {
            wal_autocheckpoint_pages: 0,
            ..IndexConfig::default()
        },
    ] {
        let cfg = FdsnwsConfig {
            index,
            ..Default::default()
        };
        assert!(cfg.validate().is_err(), "{:?}", cfg.index);
    }
    assert!(FdsnwsConfig::default().validate().is_ok());
    assert_eq!(
        FdsnwsConfig::default().index.batch_max_sections_and_spans,
        16_384
    );
    let no_row_cap = FdsnwsConfig {
        index: IndexConfig {
            batch_max_sections_and_spans: 0,
            ..IndexConfig::default()
        },
        ..Default::default()
    };
    assert!(no_row_cap.validate().is_ok(), "0 disables only the row cap");
}

#[test]
fn wal_autocheckpoint_pages_fit_sqlite_pragma_integer() {
    let accepted = FdsnwsConfig {
        index: IndexConfig {
            wal_autocheckpoint_pages: i32::MAX as u32,
            ..IndexConfig::default()
        },
        ..Default::default()
    };
    assert!(accepted.validate().is_ok());
    for pages in [i32::MAX as u32 + 1, u32::MAX] {
        let cfg = FdsnwsConfig {
            index: IndexConfig {
                wal_autocheckpoint_pages: pages,
                ..IndexConfig::default()
            },
            ..Default::default()
        };
        assert!(cfg.validate().is_err(), "accepted WAL pages {pages}");
    }
}

/// Run `create` when given, then count the `idx_spans_updated` indexes in the database.
async fn legacy_index_count(backend: support::Backend, url: &str, create: Option<&str>) -> i64 {
    macro_rules! run {
        ($pool:ty, $count:literal) => {{
            let pool = <$pool>::connect(url).await.unwrap();
            if let Some(sql) = create {
                sqlx::query(sql).execute(&pool).await.unwrap();
            }
            let n: i64 = sqlx::query_scalar($count).fetch_one(&pool).await.unwrap();
            pool.close().await;
            n
        }};
    }
    match backend {
        support::Backend::Sqlite => run!(
            sqlx::SqlitePool,
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'idx_spans_updated'"
        ),
        support::Backend::Postgres => run!(
            sqlx::PgPool,
            "SELECT COUNT(*) FROM pg_indexes WHERE indexname = 'idx_spans_updated'"
        ),
        support::Backend::Mysql | support::Backend::Mariadb => run!(
            sqlx::MySqlPool,
            "SELECT COUNT(*) FROM information_schema.statistics
             WHERE table_schema = DATABASE() AND index_name = 'idx_spans_updated'"
        ),
    }
}

/// #135: no query uses `idx_spans_updated`. A new database lacks it, and a database written by an
/// older release loses it on the next start without losing rows.
#[tokio::test]
async fn unused_spans_updated_index_is_absent_and_dropped_from_older_databases() {
    let db = TestDatabase::new().await;
    let dir = TempDir::new().unwrap();
    let mut cfg = db.index_config();
    if db.backend().is_sqlite() {
        // The in-memory fixture does not survive a reconnect.
        cfg.database_url = format!("sqlite://{}?mode=rwc", dir.path().join("a.db").display());
    }
    let url = cfg.database_url.clone();

    let driver = SqlAvailabilityIndexDriver::connect(&cfg, None)
        .await
        .unwrap();
    driver
        .replace_file_index(archive_file(1, "a/f"), Vec::new())
        .await
        .unwrap();
    drop(driver);
    assert_eq!(legacy_index_count(db.backend(), &url, None).await, 0);

    let create = "CREATE INDEX idx_spans_updated ON spans(updated_ns)";
    assert_eq!(
        legacy_index_count(db.backend(), &url, Some(create)).await,
        1
    );

    // The second start drops it, the third finds nothing to drop.
    for _ in 0..2 {
        let driver = SqlAvailabilityIndexDriver::connect(&cfg, None)
            .await
            .unwrap();
        assert_eq!(driver.list_files_for_root(1).await.unwrap().len(), 1);
        drop(driver);
        assert_eq!(legacy_index_count(db.backend(), &url, None).await, 0);
    }
}
