use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{mpsc, watch};

use crate::index::driver::AvailabilityIndexDriver;
use crate::index::scanner::{
    ResolvedArchiveRoot, index_single_file, reconcile_all_archives, reconcile_archive_root,
};
use crate::runtime::SharedState;

const WATCH_CHANNEL_CAPACITY: usize = 1024;
const WATCH_DEBOUNCE_MS: u64 = 200;

/// Spawn the non-blocking background archive indexer task combining:
/// 1. Immediate startup reconciliation (never blocks HTTP/TLS socket bind),
/// 2. Debounced `notify` recursive directory watching over configured `[[archives]]` roots,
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
        let (mut roots, mut subindex_secs, mut sweep_secs, mut watch_enabled) =
            read_index_settings(&state, base_dir.as_deref());

        // 1. Non-blocking startup reconciliation
        if !*shutdown_rx.borrow() {
            match reconcile_all_archives(&driver, &roots, subindex_secs).await {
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
        }

        let (mut event_tx, mut event_rx) = mpsc::channel::<PathBuf>(WATCH_CHANNEL_CAPACITY);
        let overflow_flag = Arc::new(AtomicBool::new(false));
        let mut watcher = if watch_enabled {
            setup_watcher(
                &roots,
                event_tx.clone(),
                Arc::clone(&overflow_flag),
                &plugin_name,
            )
        } else {
            None
        };

        let mut pending_paths: HashSet<PathBuf> = HashSet::new();
        let mut sweep_interval = make_sweep_interval(sweep_secs);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            if !pending_paths.is_empty() || overflow_flag.load(Ordering::Acquire) {
                tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    maybe_path = event_rx.recv() => {
                        if let Some(p) = maybe_path {
                            pending_paths.insert(p);
                            continue;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(WATCH_DEBOUNCE_MS)) => {
                        let overflowed = overflow_flag.swap(false, Ordering::AcqRel);
                        let batch: Vec<PathBuf> = pending_paths.drain().collect();
                        if overflowed {
                            if let Err(err) = reconcile_all_archives(&driver, &roots, subindex_secs).await {
                                log_structured(
                                    "WARN",
                                    &plugin_name,
                                    &format!("availability overflow reconciliation failed: {err}"),
                                );
                            }
                        } else {
                            process_changed_paths(&driver, &roots, &batch, subindex_secs, &plugin_name).await;
                        }
                    }
                }
                continue;
            }

            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                res = reload_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                    let (new_roots, new_subindex, new_sweep, new_watch) =
                        read_index_settings(&state, base_dir.as_deref());
                    roots = new_roots;
                    subindex_secs = new_subindex;
                    sweep_secs = new_sweep;
                    watch_enabled = new_watch;
                    sweep_interval = make_sweep_interval(sweep_secs);

                    let (tx, rx) = mpsc::channel::<PathBuf>(WATCH_CHANNEL_CAPACITY);
                    event_tx = tx;
                    event_rx = rx;
                    watcher = if watch_enabled {
                        setup_watcher(&roots, event_tx.clone(), Arc::clone(&overflow_flag), &plugin_name)
                    } else {
                        None
                    };
                    if let Err(err) = reconcile_all_archives(&driver, &roots, subindex_secs).await {
                        log_structured(
                            "WARN",
                            &plugin_name,
                            &format!("availability reload reconciliation failed: {err}"),
                        );
                    }
                }
                maybe_path = event_rx.recv() => {
                    if let Some(p) = maybe_path {
                        pending_paths.insert(p);
                    }
                }
                _ = sweep_interval.tick() => {
                    if sweep_secs > 0 {
                        if let Err(err) = reconcile_all_archives(&driver, &roots, subindex_secs).await {
                            log_structured(
                                "WARN",
                                &plugin_name,
                                &format!("availability periodic sweep failed: {err}"),
                            );
                        }
                        let _ = driver.checkpoint().await;
                    }
                }
            }
        }

        drop(watcher);
        let _ = driver.checkpoint().await;
    })
}

fn read_index_settings(
    state: &SharedState,
    base_dir: Option<&Path>,
) -> (Vec<ResolvedArchiveRoot>, u64, u64, bool) {
    let snap = state.snapshot();
    let roots = ResolvedArchiveRoot::from_configs(&snap.config.archives, base_dir);
    let subindex_secs = snap.config.index.subindex_secs.max(1);
    let sweep_secs = snap.config.index.sweep_interval_secs;
    let watch_enabled = snap.config.index.watch_enabled;
    (roots, subindex_secs, sweep_secs, watch_enabled)
}

fn make_sweep_interval(sweep_secs: u64) -> tokio::time::Interval {
    let dur = if sweep_secs == 0 {
        Duration::from_secs(3600)
    } else {
        Duration::from_secs(sweep_secs)
    };
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + dur, dur);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

fn setup_watcher(
    roots: &[ResolvedArchiveRoot],
    tx: mpsc::Sender<PathBuf>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: &str,
) -> Option<RecommendedWatcher> {
    let mut watcher = match notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else {
            overflow_flag.store(true, Ordering::Release);
            return;
        };
        if matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
        ) {
            for path in event.paths {
                if tx.try_send(path).is_err() {
                    overflow_flag.store(true, Ordering::Release);
                }
            }
        }
    }) {
        Ok(w) => w,
        Err(err) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!("failed to initialize availability filesystem watcher: {err}"),
            );
            return None;
        }
    };

    for root in roots {
        if root.root_path.exists() {
            if let Err(err) = watcher.watch(&root.root_path, RecursiveMode::Recursive) {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!(
                        "failed to watch archive root '{}': {err}",
                        root.root_path.display()
                    ),
                );
            }
        } else if let Some(parent) = root.root_path.parent()
            && parent.exists()
        {
            let _ = watcher.watch(parent, RecursiveMode::NonRecursive);
        }
    }

    Some(watcher)
}

async fn process_changed_paths(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    paths: &[PathBuf],
    subindex_secs: u64,
    plugin_name: &str,
) {
    let mut roots_needing_full_sweep: HashSet<i64> = HashSet::new();

    for path in paths {
        let Some(root) = roots.iter().find(|r| path.starts_with(&r.root_path)) else {
            continue;
        };
        if path.is_dir() {
            roots_needing_full_sweep.insert(root.root_id);
            continue;
        }
        if let Err(err) = index_single_file(driver, root, path, subindex_secs).await {
            log_structured(
                "WARN",
                plugin_name,
                &format!("incremental index error for '{}': {err}", path.display()),
            );
        }
    }

    for root_id in roots_needing_full_sweep {
        if let Some(root) = roots.iter().find(|r| r.root_id == root_id)
            && let Err(err) = reconcile_archive_root(driver, root, subindex_secs).await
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
