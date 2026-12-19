//! Index watcher/scanner vs. concurrent archive purges (#90). No sleeps on the watcher's batch
//! window: a test waits on what the indexer has done, so the debounce constants can change.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crust_fdsnws::config::{ArchiveConfig, FdsnwsConfig, IndexConfig};
use crust_fdsnws::index::watcher::spawn_availability_indexer;
use crust_fdsnws::index::*;
use crust_fdsnws::runtime::FdsnwsState;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use tempfile::TempDir;
use tokio::sync::watch;

mod support;
use support::TestDatabase;

fn rec(sta: &str) -> Vec<u8> {
    rec_at(sta, 0)
}

/// One 512-byte record of 10 s of `sta` starting `start_secs` into the day.
fn rec_at(sta: &str, start_secs: u32) -> Vec<u8> {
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
    fs::write(&path, rec(sta)).unwrap();
    path
}

/// `spans` gapped records in one file: one section and `spans` disjoint spans.
fn write_fragmented(dir: &Path, sta: &str, spans: u32) -> PathBuf {
    fs::create_dir_all(dir).unwrap();
    let mut bytes = Vec::new();
    for i in 0..spans {
        bytes.extend_from_slice(&rec_at(sta, i * 30));
    }
    let path = dir.join(format!("IU.{sta}.00.LHZ.D.2024.001"));
    fs::write(&path, bytes).unwrap();
    path
}

#[derive(Debug)]
struct HookDriver {
    inner: SqlAvailabilityIndexDriver,
    /// `delete_files_not_in` calls, one per completed full-root reconcile.
    sweeps: AtomicUsize,
    /// Delete this file when its state is looked up, i.e. between `metadata()` and `File::open()`.
    unlink_on_lookup: Mutex<Option<(String, PathBuf)>>,
    restore_gate: Mutex<Option<(String, Gate)>>,
    prefix_delete_gate: Mutex<Option<(String, Gate)>>,
    /// Holds the next root-wide delete (an empty `present` set) until released.
    root_delete_gate: Mutex<Option<Gate>>,
    /// Notified when a held root-wide delete is dropped before it ran.
    root_delete_abandoned: tokio::sync::Notify,
    /// Root-wide deletes that reached the database.
    root_deletes: AtomicUsize,
    /// Planned section and span rows of each `apply_batch` call, in commit order.
    batch_rows: Mutex<Vec<usize>>,
    deleted: tokio::sync::Notify,
    /// Disposable database behind `inner`; declared after it so the driver drops first.
    db: TestDatabase,
}

struct NotifyOnDrop<'a>(&'a tokio::sync::Notify);

impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

/// Pair of notifies: (reached, release).
type Gate = Arc<(tokio::sync::Notify, tokio::sync::Notify)>;

impl HookDriver {
    async fn new() -> Arc<Self> {
        let db = TestDatabase::new().await;
        let inner = db.driver().await;
        Arc::new(Self {
            inner,
            sweeps: AtomicUsize::new(0),
            unlink_on_lookup: Mutex::new(None),
            restore_gate: Mutex::new(None),
            prefix_delete_gate: Mutex::new(None),
            root_delete_gate: Mutex::new(None),
            root_delete_abandoned: tokio::sync::Notify::new(),
            root_deletes: AtomicUsize::new(0),
            batch_rows: Mutex::new(Vec::new()),
            deleted: tokio::sync::Notify::new(),
            db,
        })
    }
    fn sweeps(&self) -> usize {
        self.sweeps.load(Ordering::SeqCst)
    }
    fn rows(&self) -> Vec<usize> {
        self.batch_rows.lock().unwrap().clone()
    }
    fn reset_rows(&self) {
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

impl AvailabilityIndexDriver for HookDriver {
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
        self.inner.list_files_for_root(root_id)
    }
    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> BoxFuture<'_, Result<Option<FileIndexState>, IndexError>> {
        if let Some((_, path)) = self
            .unlink_on_lookup
            .lock()
            .unwrap()
            .take_if(|(rel, _)| rel == rel_path)
        {
            fs::remove_file(path).unwrap();
        }
        let gate = self
            .restore_gate
            .lock()
            .unwrap()
            .take_if(|(rel, _)| rel == rel_path)
            .map(|(_, gate)| gate);
        let rel_path = rel_path.to_owned();
        Box::pin(async move {
            let state = self.inner.get_file_state(root_id, &rel_path).await?;
            if let Some(gate) = gate {
                gate.0.notify_one();
                gate.1.notified().await;
            }
            Ok(state)
        })
    }
    fn replace_file_index(
        &self,
        file: NewArchiveFile,
        sections: Vec<NewSection>,
    ) -> BoxFuture<'_, Result<i64, IndexError>> {
        self.inner.replace_file_index(file, sections)
    }
    fn append_file_index(&self, update: AppendFileUpdate) -> BoxFuture<'_, Result<(), IndexError>> {
        self.inner.append_file_index(update)
    }
    fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            self.deleted.notify_one();
            self.inner.delete_file(file_id).await
        })
    }
    fn apply_batch(&self, writes: Vec<IndexWrite>) -> BoxFuture<'_, Result<(), IndexError>> {
        self.batch_rows
            .lock()
            .unwrap()
            .push(writes.iter().map(planned_section_and_span_rows).sum());
        self.inner.apply_batch(writes)
    }
    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        let rel_dir = rel_dir.to_owned();
        let gate = self
            .prefix_delete_gate
            .lock()
            .unwrap()
            .take_if(|(rel, _)| rel == &rel_dir)
            .map(|(_, gate)| gate);
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.0.notify_one();
                gate.1.notified().await;
            }
            self.inner.delete_files_under(root_id, &rel_dir).await
        })
    }

    fn delete_files_not_in(
        &self,
        root_id: i64,
        present: &HashSet<String>,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        self.sweeps.fetch_add(1, Ordering::SeqCst);
        let root_wide = present.is_empty();
        let present = present.clone();
        let gate = self.root_delete_gate.lock().unwrap().take_if(|_| root_wide);
        Box::pin(async move {
            if let Some(gate) = gate {
                let abandoned = NotifyOnDrop(&self.root_delete_abandoned);
                gate.0.notify_one();
                gate.1.notified().await;
                std::mem::forget(abandoned);
            }
            if root_wide {
                self.root_deletes.fetch_add(1, Ordering::SeqCst);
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
        self.inner.checkpoint()
    }
}

fn archives(root: &Path) -> Vec<ArchiveConfig> {
    vec![ArchiveConfig {
        name: "a".into(),
        layout: "sds".into(),
        path: root.to_string_lossy().into_owned(),
        template: String::new(),
    }]
}

async fn stations(driver: &HookDriver) -> HashSet<String> {
    driver
        .query_spans(&SpanQuery::default())
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.station)
        .collect()
}

fn spawn(root: &Path, hook: &Arc<HookDriver>) -> (watch::Sender<u64>, watch::Sender<bool>) {
    let (reload_tx, shutdown_tx, _) = spawn_with_handle(root, hook);
    (reload_tx, shutdown_tx)
}

fn spawn_with_handle(
    root: &Path,
    hook: &Arc<HookDriver>,
) -> (
    watch::Sender<u64>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    spawn_with_sweep_interval(root, hook, 3600)
}

fn spawn_with_sweep_interval(
    root: &Path,
    hook: &Arc<HookDriver>,
    sweep_interval_secs: u64,
) -> (
    watch::Sender<u64>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let cfg = FdsnwsConfig {
        archives: archives(root),
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs,
            watch_enabled: true,
            read_pool_size: 1,
            ..IndexConfig::default()
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&driver)).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle =
        spawn_availability_indexer("t".into(), None, state, driver, reload_rx, shutdown_rx);
    (reload_tx, shutdown_tx, handle)
}

async fn wait_until(mut done: impl AsyncFnMut() -> bool) -> bool {
    for _ in 0..100 {
        if done().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Write a new file straight into the root until the watcher indexes it: the watcher is then armed,
/// and the indexer loop handles one batch at a time, so earlier batches are on their way through.
/// Startup registers the watcher before reconciling, so the probe may be indexed by the startup
/// reconcile; tests that sample `sweeps()` first wait for the startup reconcile to finish.
async fn sync_watcher(root: &Path, hook: &HookDriver, sta: &str) {
    for _ in 0..5 {
        fs::write(root.join(sta), rec(sta)).unwrap();
        if wait_until(async || stations(hook).await.contains(sta)).await {
            return;
        }
    }
    panic!("watcher never indexed {sta}");
}

// Item 1: removing an empty directory must not walk the whole root.
#[tokio::test]
async fn removing_an_empty_dir_does_not_sweep_the_root() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "KEEP");
    let empty = root.join("2023/IU/OLD/LHZ.D");
    fs::create_dir_all(&empty).unwrap();
    let hook = HookDriver::new().await;
    let _senders = spawn(&root, &hook);
    sync_watcher(&root, &hook, "ARMED").await;
    // The startup reconcile may have indexed ARMED itself; wait until its sweep is counted.
    assert!(wait_until(async || hook.sweeps() >= 1).await);
    let before = hook.sweeps();

    fs::remove_dir(&empty).unwrap();
    // The rmdir may share a batch with S1, whose sweep could then pick up S2; S3 is past it.
    for sta in ["S1", "S2", "S3"] {
        sync_watcher(&root, &hook, sta).await;
    }
    assert_eq!(hook.sweeps(), before, "empty rmdir swept the whole root");
}

// Guard for item 1: a directory that leaves with its indexed files (one event) is still pruned.
#[tokio::test]
async fn moving_an_indexed_dir_away_still_prunes_it() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "MOVED");
    let hook = HookDriver::new().await;
    let _senders = spawn(&root, &hook);
    sync_watcher(&root, &hook, "ARMED").await;

    fs::rename(root.join("2024/IU/MOVED"), tmp.path().join("elsewhere")).unwrap();
    assert!(
        wait_until(async || !stations(&hook).await.contains("MOVED")).await,
        "rows under a moved-away dir were not pruned"
    );
}

#[tokio::test]
async fn moving_an_indexed_ignored_extension_dir_away_prunes_it() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root.join("incoming.tmp"), "MOVED");
    write_day(&root.join("plain"), "PLAIN");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_sweep_interval(&root, &hook, 0);
    // Startup registers the watcher before reconciling the root.
    assert!(wait_until(async || hook.sweeps() == 1).await);
    assert_eq!(
        stations(&hook).await,
        HashSet::from(["MOVED".into(), "PLAIN".into()])
    );

    fs::rename(root.join("incoming.tmp"), tmp.path().join("away-tmp")).unwrap();
    // The later plain rename proves the watcher has processed the move-out events.
    fs::rename(root.join("plain"), tmp.path().join("away-plain")).unwrap();
    assert!(
        wait_until(async || !stations(&hook).await.contains("PLAIN")).await,
        "watcher did not purge the plain directory moved after incoming.tmp"
    );
    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();

    assert_eq!(hook.sweeps(), 1, "a reconciliation masked watcher behavior");
    assert_eq!(
        stations(&hook).await,
        HashSet::new(),
        "stale spans survived the move-out of incoming.tmp"
    );
}

#[tokio::test]
async fn returning_directory_before_purge_preserves_its_rows() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/BACK");
    write_day(&root, "BACK");
    let hook = HookDriver::new().await;
    let cfg = FdsnwsConfig {
        archives: archives(&root),
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs: 3600,
            watch_enabled: true,
            watch_debounce_ms: 1000,
            watch_flush_max_ms: 1000,
            ..IndexConfig::default()
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, driver.clone()).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "returning-dir".into(),
        None,
        state,
        driver,
        reload_rx,
        shutdown_rx,
    );
    assert!(wait_until(async || stations(&hook).await.contains("BACK")).await);

    // Hold the prefix-delete call itself: the delete may commit, but the flush must re-index the
    // returned directory before it completes (rows only missing inside that one flush).
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/BACK".into(), gate.clone()));
    let moved = tmp.path().join("moved-return");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(3), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");
    fs::rename(&moved, &original).unwrap();
    gate.1.notify_one();
    let before_sweep = hook.sweeps();
    let _ = reload_tx.send(1);
    assert!(wait_until(async || hook.sweeps() > before_sweep).await);

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .unwrap()
        .unwrap();
    assert!(
        stations(&hook).await.contains("BACK"),
        "restored directory rows were purged"
    );
}

#[tokio::test]
async fn returned_directory_reindex_commits_within_the_section_and_span_cap() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/CAPPED");
    // Four files, each one section of three disjoint spans: four planned rows per file.
    for i in 0..4 {
        write_fragmented(&original.join("LHZ.D"), &format!("CAP{i}"), 3);
    }
    let hook = HookDriver::new().await;
    let cfg = FdsnwsConfig {
        archives: archives(&root),
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs: 3600,
            watch_enabled: true,
            watch_debounce_ms: 1000,
            watch_flush_max_ms: 1000,
            batch_max_sections_and_spans: 5,
            ..IndexConfig::default()
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, driver.clone()).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "capped-return".into(),
        None,
        state,
        driver,
        reload_rx,
        shutdown_rx,
    );
    assert!(wait_until(async || stations(&hook).await.len() == 4).await);
    hook.reset_rows();

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/CAPPED".into(), gate.clone()));
    let moved = tmp.path().join("capped-away");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(3), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");
    fs::rename(&moved, &original).unwrap();
    gate.1.notify_one();
    assert!(
        wait_until(async || hook.rows().len() >= 4).await,
        "returned directory rows were not reindexed"
    );
    assert!(
        wait_until(async || stations(&hook).await.len() == 4).await,
        "returned directory rows were not reindexed"
    );

    let rows = hook.rows();
    assert!(
        rows.iter().all(|rows| *rows <= 5),
        "the returned directory reindex exceeded batch_max_sections_and_spans: {rows:?}"
    );
    assert!(
        rows.len() >= 4,
        "the returned directory reindex was not split at the row cap: {rows:?}"
    );
    assert_eq!(hook.count_spans().await.unwrap(), 12);
    let _ = reload_tx;
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();
}

#[tokio::test]
async fn returned_directory_reindex_batches_repaired_files_within_row_cap() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/BATCHED");
    // Four files, each one section of three disjoint spans: four planned rows per file.
    for i in 0..4 {
        write_fragmented(&original.join("LHZ.D"), &format!("BAT{i}"), 3);
    }
    let hook = HookDriver::new().await;
    let cfg = FdsnwsConfig {
        archives: archives(&root),
        index: hook.db.index_settings(IndexConfig {
            sweep_interval_secs: 3600,
            watch_enabled: true,
            watch_debounce_ms: 1000,
            watch_flush_max_ms: 1000,
            batch_max_sections_and_spans: 8,
            ..IndexConfig::default()
        }),
        ..Default::default()
    };
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let state = FdsnwsState::with_availability_index(cfg, driver.clone()).unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "batched-return".into(),
        None,
        state,
        driver,
        reload_rx,
        shutdown_rx,
    );
    assert!(wait_until(async || stations(&hook).await.len() == 4).await);
    hook.reset_rows();

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/BATCHED".into(), gate.clone()));
    let moved = tmp.path().join("batched-away");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(3), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");
    fs::rename(&moved, &original).unwrap();
    gate.1.notify_one();
    assert!(
        wait_until(async || hook.rows().len() >= 2 && stations(&hook).await.len() == 4).await,
        "returned directory rows were not reindexed"
    );

    assert_eq!(
        hook.rows(),
        vec![8, 8],
        "the returned directory reindex did not fill batches within the row cap"
    );
    assert_eq!(hook.count_spans().await.unwrap(), 12);
    let _ = reload_tx;
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(6), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();
}

#[tokio::test]
async fn directory_returned_while_prefix_delete_is_held_keeps_its_spans() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/HELD");
    write_day(&root, "HELD");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.contains("HELD")).await);

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/HELD".into(), gate.clone()));
    let moved = tmp.path().join("held-away");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");

    fs::rename(&moved, &original).unwrap();
    gate.1.notify_one();
    // A later indexed file proves the loop processed a subsequent watch flush without a full
    // sweep that could repair the row we are checking.
    sync_watcher(&root, &hook, "AFTER").await;
    let held_spans = hook
        .query_spans(&SpanQuery {
            exact_stations: Some(vec!["HELD".into()]),
            ..SpanQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(
        held_spans.len(),
        1,
        "returned directory's spans were lost after the held prefix delete"
    );
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();
}

#[tokio::test]
async fn directory_replaced_by_symlink_while_prefix_delete_is_held_is_not_reindexed() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/LINK");
    write_day(&root, "LINK");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.contains("LINK")).await);

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/LINK".into(), gate.clone()));
    let moved = tmp.path().join("held-away");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");

    // The regular scanner skips directory symlinks, so the repair must not follow one either.
    std::os::unix::fs::symlink(&moved, &original).unwrap();
    gate.1.notify_one();
    // A later indexed file proves the loop processed a subsequent watch flush without a full
    // sweep that could repair the row we are checking.
    sync_watcher(&root, &hook, "AFTER").await;
    let held_spans = hook
        .query_spans(&SpanQuery {
            exact_stations: Some(vec!["LINK".into()]),
            ..SpanQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(
        held_spans.len(),
        0,
        "a directory symlink was re-indexed by the post-delete repair"
    );
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();
}

#[tokio::test]
async fn shutdown_during_held_prefix_delete_preserves_rows_for_restart() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let original = root.join("2024/IU/SHUT");
    write_day(&root, "SHUT");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.contains("SHUT")).await);

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.prefix_delete_gate.lock().unwrap() = Some(("2024/IU/SHUT".into(), gate.clone()));
    let moved = tmp.path().join("shutdown-away");
    fs::rename(&original, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .expect("watcher did not reach the prefix delete");
    fs::rename(&moved, &original).unwrap();
    let _ = shutdown_tx.send(true);
    gate.1.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();

    assert_eq!(
        hook.count_spans().await.unwrap(),
        1,
        "shutdown committed a stale prefix delete after the directory returned"
    );

    let (_reload_tx, shutdown_tx, restart) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.contains("SHUT")).await);
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), restart)
        .await
        .expect("restarted indexer did not stop")
        .unwrap();
    assert_eq!(hook.count_spans().await.unwrap(), 1);
}

// A root-wide delete waiting on the writer lock must not commit once the root is back: the
// reindex that would repair it ignores shutdown and loses rows to the 5 s shutdown deadline.
#[tokio::test]
async fn root_returned_while_root_delete_is_held_keeps_its_rows() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "HELD");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.contains("HELD")).await);

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.root_delete_gate.lock().unwrap() = Some(gate.clone());
    let moved = tmp.path().join("arch-away");
    fs::rename(&root, &moved).unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .expect("watcher did not reach the root delete");

    fs::rename(&moved, &root).unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        hook.root_delete_abandoned.notified(),
    )
    .await
    .expect("the root delete kept waiting after the root returned");
    let stopped = std::time::Instant::now();
    let _ = shutdown_tx.send(true);
    gate.1.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();

    assert!(stopped.elapsed() < Duration::from_secs(2));
    assert_eq!(hook.root_deletes.load(Ordering::SeqCst), 0);
    assert_eq!(stations(&hook).await, HashSet::from(["HELD".to_owned()]));
}

// Removals queued while the loop is busy are not flushed by it: stopping must drain them, or the
// rows of folders that are already gone survive until the next startup.
#[tokio::test]
async fn shutdown_drains_removals_queued_behind_a_busy_flush() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "GONE");
    write_day(&root.join("incoming.tmp"), "TMPG");
    write_day(&root, "KEEP");
    let hook = HookDriver::new().await;
    let (_reload_tx, shutdown_tx, handle) = spawn_with_handle(&root, &hook);
    assert!(wait_until(async || stations(&hook).await.len() == 3).await);

    // Hold the first flush inside its file lookup, so the removals queue behind it.
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.restore_gate.lock().unwrap() = Some(("TRIGGER".into(), gate.clone()));
    fs::write(root.join("TRIGGER"), rec("TRIG")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.0.notified())
        .await
        .expect("watcher did not flush the trigger file");
    fs::rename(root.join("2024/IU/GONE"), tmp.path().join("gone-away")).unwrap();
    fs::rename(root.join("incoming.tmp"), tmp.path().join("tmp-away")).unwrap();
    // Nothing observable says the watcher callback admitted them; they are only inotify events.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _ = shutdown_tx.send(true);
    gate.1.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("indexer did not stop")
        .unwrap();

    let left = stations(&hook).await;
    assert!(left.contains("KEEP"), "{left:?}");
    assert!(!left.contains("GONE"), "the removed folder kept its rows");
    assert!(
        !left.contains("TMPG"),
        "the removed .tmp folder kept its rows"
    );
}

// The same race through the reconcile that recovery, reload and the periodic sweep run.
#[tokio::test]
async fn reconcile_abandons_a_root_delete_when_the_root_returns() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    write_day(&root, "HELD");
    let hook = HookDriver::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    reconcile_archive_root(
        &driver,
        &ResolvedArchiveRoot::from_configs(&archives(&root), None)[0],
        3600,
    )
    .await
    .unwrap();
    assert_eq!(hook.count_spans().await.unwrap(), 1);

    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *hook.root_delete_gate.lock().unwrap() = Some(gate.clone());
    let moved = tmp.path().join("arch-away");
    fs::rename(&root, &moved).unwrap();
    let rid = ResolvedArchiveRoot::from_configs(&archives(&root), None)[0].clone();
    let reconcile = tokio::spawn({
        let driver = driver.clone();
        async move { reconcile_archive_root(&driver, &rid, 3600).await }
    });
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .expect("reconcile did not reach the root delete");
    fs::rename(&moved, &root).unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        hook.root_delete_abandoned.notified(),
    )
    .await
    .expect("the root delete kept waiting after the root returned");
    let report = reconcile.await.unwrap().unwrap();

    assert_eq!(report.files_deleted, 0);
    assert_eq!(hook.root_deletes.load(Ordering::SeqCst), 0);
    assert_eq!(stations(&hook).await, HashSet::from(["HELD".to_owned()]));
}

// Item 3: a watch() error part-way through a recursive watch must be retried. The vanished-dir
// race cannot be forced from the filesystem, so EACCES takes the same error path.
#[tokio::test]
async fn failed_recursive_watch_is_retried() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let dir = root.join("2024/IU/LOCK/LHZ.D");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::read_dir(&dir).is_ok() {
        return; // running as root: permissions are ignored
    }
    let hook = HookDriver::new().await;
    let _senders = spawn(&root, &hook);
    sync_watcher(&root, &hook, "ARMED").await;
    let before = hook.sweeps();

    // The chmod is seen by the watched parent: a directory event, hence a sweep and a retry.
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(wait_until(async || hook.sweeps() > before).await);
    write_day(&root, "LOCK");
    assert!(
        wait_until(async || stations(&hook).await.contains("LOCK")).await,
        "dir that failed watch registration is still unwatched"
    );
}

// Item 2: a file unlinked between metadata() and File::open() must not abort the root reconcile.
#[tokio::test]
async fn file_vanishing_before_open_does_not_abort_the_reconcile() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let purged_earlier = write_day(&root, "GONE");
    write_day(&root, "KEEP");
    let hook = HookDriver::new().await;
    let driver: Arc<dyn AvailabilityIndexDriver> = hook.clone();
    let roots = ResolvedArchiveRoot::from_configs(&archives(&root), None);
    reconcile_archive_root(&driver, &roots[0], 3600)
        .await
        .unwrap();
    assert!(stations(&hook).await.contains("GONE"));

    fs::remove_file(purged_earlier).unwrap();
    let racer = write_day(&root, "RACE");
    let rel = racer.strip_prefix(&root).unwrap().to_string_lossy().into();
    *hook.unlink_on_lookup.lock().unwrap() = Some((rel, racer));

    reconcile_archive_root(&driver, &roots[0], 3600)
        .await
        .expect("root reconcile aborted");
    assert_eq!(stations(&hook).await, HashSet::from(["KEEP".to_string()]));
}
