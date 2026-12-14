use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::index::driver::{AvailabilityIndexDriver, IndexWrite};
use crate::index::scanner::{
    ResolvedArchiveRoot, ScanSettings, apply_writes, plan_single_file, reconcile_all,
    reconcile_root, should_skip_rel_path,
};
use crate::index::span_cache::AvailabilitySpanCache;
use crate::runtime::SharedState;

/// Paths reported by the watcher since the last flush. A set, so a burst takes one slot per file
/// however many writes it makes, and never overflows into a full archive walk.
#[derive(Debug, Default)]
struct PendingEvents {
    paths: Mutex<HashSet<PathBuf>>,
    arrived: Notify,
}

impl PendingEvents {
    fn paths(&self) -> MutexGuard<'_, HashSet<PathBuf>> {
        self.paths.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct IndexSettings {
    roots: Vec<ResolvedArchiveRoot>,
    scan: ScanSettings,
    /// `scan` with the first-scan pause, for the startup and reload reconciliations.
    first_scan: ScanSettings,
    sweep_secs: u64,
    watch_enabled: bool,
    debounce: Duration,
    flush_max: Duration,
}

/// Roots still to (re-)watch; `true` once a failure was logged, so retries stay quiet.
type PendingWatches = HashMap<i64, bool>;

/// Override for tests only: Span Snapshot refresh cadence (ms) when `sweep_interval_secs = 0`.
#[doc(hidden)]
pub static SWEEP_ZERO_REFRESH_MS: AtomicU64 = AtomicU64::new(60_000);

/// Spawn the non-blocking background archive indexer task combining:
/// 1. Debounced `notify` recursive directory watching over configured `[[archives]]` roots,
/// 2. Startup reconciliation (never blocks HTTP/TLS socket bind),
/// 3. Periodic `[index].sweep_interval_secs` fallback sweeps + SQLite WAL checkpoints,
/// 4. Live reload handling when `[[archives]]` or `[index]` changes.
pub fn spawn_availability_indexer(
    plugin_name: String,
    base_dir: Option<PathBuf>,
    state: SharedState,
    driver: Arc<dyn AvailabilityIndexDriver>,
    mut reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let span_cache = ensure_span_cache(&state);
        let mut settings = read_index_settings(&state, base_dir.as_deref());

        // Register first so changes during reconciliation are queued for the event loop.
        let mut events = Arc::new(PendingEvents::default());
        let overflow_flag = Arc::new(AtomicBool::new(false));
        let (mut watcher, mut pending_root_watches) = if settings.watch_enabled {
            setup_watcher_async(
                settings.roots.clone(),
                Arc::clone(&events),
                Arc::clone(&overflow_flag),
                plugin_name.clone(),
            )
            .await
        } else {
            (None, PendingWatches::new())
        };

        if !*shutdown_rx.borrow() {
            match reconcile_all(
                &driver,
                &settings.roots,
                settings.first_scan,
                Some(&shutdown_rx),
            )
            .await
            {
                Ok(rep) => {
                    log_structured(
                        "INFO",
                        &plugin_name,
                        &format!(
                            "availability startup reconciliation complete: seen={} unchanged={} appended={} reindexed={} deleted={}",
                            rep.files_seen,
                            rep.files_skipped_unchanged,
                            rep.files_appended,
                            rep.files_reindexed,
                            rep.files_deleted
                        ),
                    );
                }
                Err(err) => {
                    log_structured(
                        "WARN",
                        &plugin_name,
                        &format!("availability startup reconciliation failed: {err}"),
                    );
                }
            }
            let _ = driver.checkpoint().await;
            refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
        }

        let mut first_pending_at: Option<Instant> = None;
        let mut flush_deadline: Option<Instant> = None;
        let mut sweep_interval = make_sweep_interval(settings.sweep_secs);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            if overflow_flag.load(Ordering::Acquire) && flush_deadline.is_none() {
                arm_flush_deadline(&mut first_pending_at, &mut flush_deadline, &settings);
            }

            let sleep_target = flush_deadline.unwrap_or_else(Instant::now);

            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep_until(sleep_target), if flush_deadline.is_some() => {
                    first_pending_at = None;
                    flush_deadline = None;
                    flush_pending_events(
                        &driver,
                        &settings,
                        &events,
                        &overflow_flag,
                        &mut watcher,
                        &mut pending_root_watches,
                        &plugin_name,
                        &shutdown_rx,
                    )
                    .await;
                }
                res = reload_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                    settings = read_index_settings(&state, base_dir.as_deref());
                    sweep_interval = make_sweep_interval(settings.sweep_secs);

                    first_pending_at = None;
                    flush_deadline = None;
                    overflow_flag.store(false, Ordering::Release);

                    drop(watcher);
                    events = Arc::new(PendingEvents::default());
                    let (new_watcher, new_pending_watches) = if settings.watch_enabled {
                        setup_watcher_async(
                            settings.roots.clone(),
                            Arc::clone(&events),
                            Arc::clone(&overflow_flag),
                            plugin_name.clone(),
                        )
                        .await
                    } else {
                        (None, PendingWatches::new())
                    };
                    watcher = new_watcher;
                    pending_root_watches = new_pending_watches;

                    if let Err(err) = reconcile_all(
                        &driver,
                        &settings.roots,
                        settings.first_scan,
                        Some(&shutdown_rx),
                    )
                    .await
                    {
                        log_structured(
                            "WARN",
                            &plugin_name,
                            &format!("availability reload reconciliation failed: {err}"),
                        );
                    }
                    let _ = driver.checkpoint().await;
                    refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
                }
                () = events.arrived.notified() => {
                    // A permit can outlive the flush that already took its paths.
                    if !events.paths().is_empty() || overflow_flag.load(Ordering::Acquire) {
                        arm_flush_deadline(&mut first_pending_at, &mut flush_deadline, &settings);
                    }
                }
                _ = sweep_interval.tick() => {
                    if !pending_root_watches.is_empty() && watcher.is_some() {
                        let _ = upgrade_pending_watches_async(
                            &mut watcher,
                            &settings.roots,
                            &mut pending_root_watches,
                            &plugin_name,
                        )
                        .await;
                    }
                    if settings.sweep_secs > 0 {
                        if let Err(err) = reconcile_all(
                            &driver,
                            &settings.roots,
                            settings.scan,
                            Some(&shutdown_rx),
                        )
                        .await
                        {
                            log_structured(
                                "WARN",
                                &plugin_name,
                                &format!("availability periodic sweep failed: {err}"),
                            );
                        }
                        let _ = driver.checkpoint().await;
                    }
                    // Keep Span Snapshot bounded-staleness refresh running even when sweep_secs == 0.
                    refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
                }
            }
        }

        drop(watcher);
        let _ = driver.checkpoint().await;
    })
}

fn arm_flush_deadline(
    first_pending_at: &mut Option<Instant>,
    flush_deadline: &mut Option<Instant>,
    settings: &IndexSettings,
) {
    let now = Instant::now();
    let first = *first_pending_at.get_or_insert(now);
    let max_deadline = first + settings.flush_max;
    let next_debounce = now + settings.debounce;
    *flush_deadline = Some(next_debounce.min(max_deadline));
}

fn ensure_span_cache(state: &SharedState) -> Arc<AvailabilitySpanCache> {
    if let Some(existing) = state.snapshot().span_cache.clone() {
        return existing;
    }
    let cache = Arc::new(AvailabilitySpanCache::new());
    state.set_span_cache(Some(Arc::clone(&cache)));
    cache
}

async fn refresh_span_cache(
    state: &SharedState,
    driver: &Arc<dyn AvailabilityIndexDriver>,
    span_cache: &AvailabilitySpanCache,
    plugin_name: &str,
) {
    let index_cfg = state.snapshot().config.index.clone();
    if let Err(err) = span_cache
        .refresh(driver.as_ref(), &index_cfg, plugin_name)
        .await
    {
        log_structured(
            "WARN",
            plugin_name,
            &format!("availability Span Snapshot refresh failed: {err}"),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_pending_events(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    settings: &IndexSettings,
    events: &PendingEvents,
    overflow_flag: &AtomicBool,
    watcher: &mut Option<RecommendedWatcher>,
    pending_root_watches: &mut PendingWatches,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
) {
    let overflowed = overflow_flag.swap(false, Ordering::AcqRel);
    let batch: Vec<PathBuf> = events.paths().drain().collect();
    let roots = &settings.roots;

    let upgraded_roots = if !pending_root_watches.is_empty() && watcher.is_some() {
        upgrade_pending_watches_async(watcher, roots, pending_root_watches, plugin_name).await
    } else {
        HashSet::new()
    };

    if overflowed {
        if let Err(err) = reconcile_all(driver, roots, settings.scan, Some(shutdown_rx)).await {
            log_structured(
                "WARN",
                plugin_name,
                &format!("availability overflow reconciliation failed: {err}"),
            );
        }
        return;
    }

    process_changed_paths(
        driver,
        roots,
        &batch,
        upgraded_roots,
        watcher,
        pending_root_watches,
        settings.scan,
        plugin_name,
        shutdown_rx,
    )
    .await;
}

fn read_index_settings(state: &SharedState, base_dir: Option<&Path>) -> IndexSettings {
    let snap = state.snapshot();
    let index = &snap.config.index;
    let scan = ScanSettings {
        subindex_secs: index.subindex_secs.max(1),
        batch_max_files: index.batch_max_files,
        chunk_pause: Duration::ZERO,
    };
    IndexSettings {
        roots: ResolvedArchiveRoot::from_configs(&snap.config.archives, base_dir),
        scan,
        first_scan: ScanSettings {
            chunk_pause: Duration::from_millis(index.scan_pause_ms),
            ..scan
        },
        sweep_secs: index.sweep_interval_secs,
        watch_enabled: index.watch_enabled,
        debounce: Duration::from_millis(index.watch_debounce_ms),
        flush_max: Duration::from_millis(index.watch_flush_max_ms),
    }
}

fn make_sweep_interval(sweep_secs: u64) -> tokio::time::Interval {
    let dur = if sweep_secs == 0 {
        Duration::from_millis(SWEEP_ZERO_REFRESH_MS.load(Ordering::Acquire).max(1))
    } else {
        Duration::from_secs(sweep_secs)
    };
    let mut interval = tokio::time::interval_at(Instant::now() + dur, dur);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

async fn setup_watcher_async(
    roots: Vec<ResolvedArchiveRoot>,
    events: Arc<PendingEvents>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: String,
) -> (Option<RecommendedWatcher>, PendingWatches) {
    tokio::task::spawn_blocking(move || setup_watcher(&roots, events, overflow_flag, &plugin_name))
        .await
        .unwrap_or_else(|_| (None, PendingWatches::new()))
}

fn watch_nearest_ancestor(watcher: &mut RecommendedWatcher, path: &Path) {
    for ancestor in path.ancestors().skip(1) {
        if ancestor.is_dir() {
            let _ = watcher.watch(ancestor, RecursiveMode::NonRecursive);
            break;
        }
    }
}

fn setup_watcher(
    roots: &[ResolvedArchiveRoot],
    events: Arc<PendingEvents>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: &str,
) -> (Option<RecommendedWatcher>, PendingWatches) {
    let mut watcher = match notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else {
            overflow_flag.store(true, Ordering::Release);
            events.arrived.notify_one();
            return;
        };
        if matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
        ) {
            events.paths().extend(event.paths);
            events.arrived.notify_one();
        }
    }) {
        Ok(w) => w,
        Err(err) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!("failed to initialize availability filesystem watcher: {err}"),
            );
            return (None, PendingWatches::new());
        }
    };

    let mut pending_root_watches = PendingWatches::new();
    for root in roots {
        if root.root_path.is_dir() {
            if let Err(err) = watcher.watch(&root.root_path, RecursiveMode::Recursive) {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!(
                        "failed to watch archive root '{}': {err}",
                        root.root_path.display()
                    ),
                );
                // A dir vanishing mid-walk leaves the rest unwatched, so retry. The inotify
                // watch limit does not clear by retrying.
                // shortcut: a lasting error (EACCES) re-walks the root on every flush; add
                // backoff if that shows up in CPU.
                if !matches!(err.kind, notify::ErrorKind::MaxFilesWatch) {
                    pending_root_watches.insert(root.root_id, true);
                }
            }
        } else {
            watch_nearest_ancestor(&mut watcher, &root.root_path);
            pending_root_watches.insert(root.root_id, false);
        }
    }

    (Some(watcher), pending_root_watches)
}

async fn upgrade_pending_watches_async(
    watcher: &mut Option<RecommendedWatcher>,
    roots: &[ResolvedArchiveRoot],
    pending_root_watches: &mut PendingWatches,
    plugin_name: &str,
) -> HashSet<i64> {
    let Some(mut w) = watcher.take() else {
        return HashSet::new();
    };
    let roots_owned = roots.to_vec();
    let mut pending_owned = std::mem::take(pending_root_watches);
    let plugin_owned = plugin_name.to_string();

    let res = tokio::task::spawn_blocking(move || {
        let mut upgraded = HashSet::new();
        for root in &roots_owned {
            if !pending_owned.contains_key(&root.root_id) {
                continue;
            }
            if root.root_path.is_dir() {
                match w.watch(&root.root_path, RecursiveMode::Recursive) {
                    Ok(()) => {
                        pending_owned.remove(&root.root_id);
                        upgraded.insert(root.root_id);
                    }
                    Err(err) => {
                        let give_up = matches!(err.kind, notify::ErrorKind::MaxFilesWatch);
                        if give_up || pending_owned.insert(root.root_id, true) == Some(false) {
                            log_structured(
                                "WARN",
                                &plugin_owned,
                                &format!(
                                    "failed to upgrade watch for archive root '{}': {err}",
                                    root.root_path.display()
                                ),
                            );
                        }
                        if give_up {
                            pending_owned.remove(&root.root_id);
                        }
                    }
                }
            } else {
                // Ensure the nearest existing intermediate ancestor is watched in case subdirs were created.
                watch_nearest_ancestor(&mut w, &root.root_path);
            }
        }
        (w, pending_owned, upgraded)
    })
    .await;

    match res {
        Ok((w, remaining, upgraded)) => {
            *watcher = Some(w);
            *pending_root_watches = remaining;
            upgraded
        }
        Err(_) => HashSet::new(),
    }
}

async fn watch_deleted_root_ancestor_async(
    watcher: &mut Option<RecommendedWatcher>,
    root_path: PathBuf,
) {
    let Some(mut w) = watcher.take() else {
        return;
    };
    let res = tokio::task::spawn_blocking(move || {
        watch_nearest_ancestor(&mut w, &root_path);
        w
    })
    .await;
    if let Ok(w) = res {
        *watcher = Some(w);
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_changed_paths(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    paths: &[PathBuf],
    mut roots_needing_full_sweep: HashSet<i64>,
    watcher: &mut Option<RecommendedWatcher>,
    pending_root_watches: &mut PendingWatches,
    scan: ScanSettings,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
) {
    let mut writes = Vec::new();
    // Missing paths with no row of their own: per root, the `rel/` prefix each would cover as a dir.
    let mut missing: HashMap<i64, Vec<String>> = HashMap::new();
    for path in paths {
        if *shutdown_rx.borrow() {
            break;
        }
        let Some(root) = roots.iter().find(|r| path.starts_with(&r.root_path)) else {
            continue;
        };

        if path == &root.root_path {
            roots_needing_full_sweep.insert(root.root_id);
            if !tokio::fs::metadata(path).await.is_ok_and(|m| m.is_dir()) {
                pending_root_watches.insert(root.root_id, false);
                watch_deleted_root_ancestor_async(watcher, root.root_path.clone()).await;
            }
            continue;
        }

        match tokio::fs::metadata(path).await {
            Ok(meta) if meta.is_dir() => {
                roots_needing_full_sweep.insert(root.root_id);
            }
            Ok(_) => match plan_single_file(driver, root, path, scan.subindex_secs).await {
                Ok((_, write)) => writes.extend(write),
                Err(err) => {
                    log_structured(
                        "WARN",
                        plugin_name,
                        &format!("incremental index error for '{}': {err}", path.display()),
                    );
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Ok(rel) = path.strip_prefix(&root.root_path) else {
                    continue;
                };
                let rel_path = rel.to_string_lossy().replace('\\', "/");
                if rel_path.is_empty() {
                    roots_needing_full_sweep.insert(root.root_id);
                    continue;
                }
                if should_skip_rel_path(&rel_path) {
                    continue;
                }
                match driver.get_file_state(root.root_id, &rel_path).await {
                    Ok(Some(prev)) => writes.push(IndexWrite::Delete(prev.file.file_id)),
                    Ok(None) => missing
                        .entry(root.root_id)
                        .or_default()
                        .push(format!("{rel_path}/")),
                    Err(q_err) => {
                        log_structured(
                            "WARN",
                            plugin_name,
                            &format!("index lookup failed for '{}': {q_err}", path.display()),
                        );
                    }
                }
            }
            Err(err) => {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!("metadata error for '{}': {err}", path.display()),
                );
            }
        }
    }

    // Commit before anything below reads the index: it reads through the reader pool, and a sweep
    // planned against the old state would append the same tail again.
    if let Err(err) = apply_writes(driver, writes).await {
        log_structured(
            "WARN",
            plugin_name,
            &format!("incremental index write failed: {err}"),
        );
    }

    // A missing path needs a sweep only if it was a directory with files still indexed under it.
    // Checked after the loop, so one read per root and this batch's own writes are already in.
    for (root_id, prefixes) in missing {
        if roots_needing_full_sweep.contains(&root_id) {
            continue;
        }
        let under_missing = |rel: &str| prefixes.iter().any(|p| rel.starts_with(p.as_str()));
        match driver.list_files_for_root(root_id).await {
            Ok(files) if !files.iter().any(|f| under_missing(&f.rel_path)) => {}
            _ => {
                roots_needing_full_sweep.insert(root_id);
            }
        }
    }

    for root_id in roots_needing_full_sweep {
        if *shutdown_rx.borrow() {
            return;
        }
        if let Some(root) = roots.iter().find(|r| r.root_id == root_id)
            && let Err(err) = reconcile_root(driver, root, scan, Some(shutdown_rx)).await
        {
            log_structured(
                "WARN",
                plugin_name,
                &format!(
                    "directory reconciliation failed for archive root '{}': {err}",
                    root.name
                ),
            );
        }
    }
}
