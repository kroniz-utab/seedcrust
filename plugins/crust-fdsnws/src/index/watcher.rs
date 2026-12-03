use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::index::driver::AvailabilityIndexDriver;
use crate::index::scanner::{
    ResolvedArchiveRoot, index_single_file, reconcile_all_archives_with_shutdown,
    reconcile_archive_root_with_shutdown, should_skip_rel_path,
};
use crate::index::span_cache::AvailabilitySpanCache;
use crate::runtime::SharedState;

const WATCH_CHANNEL_CAPACITY: usize = 1024;
const WATCH_DEBOUNCE_MS: u64 = 200;
const WATCH_MAX_COALESCE_MS: u64 = 1000;
const WATCH_MAX_BATCH_SIZE: usize = 512;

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
        let span_cache = ensure_span_cache(&state);
        let (mut roots, mut subindex_secs, mut sweep_secs, mut watch_enabled) =
            read_index_settings(&state, base_dir.as_deref());

        // 1. Non-blocking startup reconciliation
        if !*shutdown_rx.borrow() {
            match reconcile_all_archives_with_shutdown(
                &driver,
                &roots,
                subindex_secs,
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

        let (mut event_tx, mut event_rx) = mpsc::channel::<PathBuf>(WATCH_CHANNEL_CAPACITY);
        let overflow_flag = Arc::new(AtomicBool::new(false));
        let (mut watcher, mut pending_root_watches) = if watch_enabled {
            setup_watcher_async(
                roots.clone(),
                event_tx.clone(),
                Arc::clone(&overflow_flag),
                plugin_name.clone(),
            )
            .await
        } else {
            (None, HashSet::new())
        };

        let mut pending_paths: HashSet<PathBuf> = HashSet::new();
        let mut first_pending_at: Option<Instant> = None;
        let mut flush_deadline: Option<Instant> = None;
        let mut sweep_interval = make_sweep_interval(sweep_secs);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            if overflow_flag.load(Ordering::Acquire) && flush_deadline.is_none() {
                arm_flush_deadline(&mut first_pending_at, &mut flush_deadline, false);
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
                    if flush_pending_events(
                        &driver,
                        &roots,
                        &mut pending_paths,
                        &overflow_flag,
                        &mut watcher,
                        &mut pending_root_watches,
                        subindex_secs,
                        &plugin_name,
                        &shutdown_rx,
                    )
                    .await
                    {
                        refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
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

                    pending_paths.clear();
                    first_pending_at = None;
                    flush_deadline = None;
                    overflow_flag.store(false, Ordering::Release);

                    let (tx, rx) = mpsc::channel::<PathBuf>(WATCH_CHANNEL_CAPACITY);
                    event_tx = tx;
                    event_rx = rx;
                    drop(watcher);
                    let (new_watcher, new_pending_watches) = if watch_enabled {
                        setup_watcher_async(
                            roots.clone(),
                            event_tx.clone(),
                            Arc::clone(&overflow_flag),
                            plugin_name.clone(),
                        )
                        .await
                    } else {
                        (None, HashSet::new())
                    };
                    watcher = new_watcher;
                    pending_root_watches = new_pending_watches;

                    if let Err(err) = reconcile_all_archives_with_shutdown(
                        &driver,
                        &roots,
                        subindex_secs,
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
                maybe_path = event_rx.recv() => {
                    if let Some(p) = maybe_path {
                        pending_paths.insert(p);
                        let force_now = pending_paths.len() >= WATCH_MAX_BATCH_SIZE;
                        arm_flush_deadline(&mut first_pending_at, &mut flush_deadline, force_now);
                        if force_now {
                            first_pending_at = None;
                            flush_deadline = None;
                            if flush_pending_events(
                                &driver,
                                &roots,
                                &mut pending_paths,
                                &overflow_flag,
                                &mut watcher,
                                &mut pending_root_watches,
                                subindex_secs,
                                &plugin_name,
                                &shutdown_rx,
                            )
                            .await
                            {
                                refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
                            }
                        }
                    }
                }
                _ = sweep_interval.tick() => {
                    if !pending_root_watches.is_empty() && watcher.is_some() {
                        let _ = upgrade_pending_watches_async(
                            &mut watcher,
                            &roots,
                            &mut pending_root_watches,
                            &plugin_name,
                        )
                        .await;
                    }
                    if sweep_secs > 0 {
                        if let Err(err) = reconcile_all_archives_with_shutdown(
                            &driver,
                            &roots,
                            subindex_secs,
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
                        refresh_span_cache(&state, &driver, &span_cache, &plugin_name).await;
                    }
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
    force_now: bool,
) {
    let now = Instant::now();
    let first = *first_pending_at.get_or_insert(now);
    if force_now {
        *flush_deadline = Some(now);
        return;
    }
    let max_deadline = first + Duration::from_millis(WATCH_MAX_COALESCE_MS);
    let next_debounce = now + Duration::from_millis(WATCH_DEBOUNCE_MS);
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
    roots: &[ResolvedArchiveRoot],
    pending_paths: &mut HashSet<PathBuf>,
    overflow_flag: &AtomicBool,
    watcher: &mut Option<RecommendedWatcher>,
    pending_root_watches: &mut HashSet<i64>,
    subindex_secs: u64,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
) -> bool {
    let overflowed = overflow_flag.swap(false, Ordering::AcqRel);
    let batch: Vec<PathBuf> = pending_paths.drain().collect();

    let upgraded_roots = if !pending_root_watches.is_empty() && watcher.is_some() {
        upgrade_pending_watches_async(watcher, roots, pending_root_watches, plugin_name).await
    } else {
        HashSet::new()
    };

    if overflowed {
        return match reconcile_all_archives_with_shutdown(
            driver,
            roots,
            subindex_secs,
            Some(shutdown_rx),
        )
        .await
        {
            Ok(rep) => rep.files_appended > 0 || rep.files_reindexed > 0 || rep.files_deleted > 0,
            Err(err) => {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!("availability overflow reconciliation failed: {err}"),
                );
                false
            }
        };
    }

    process_changed_paths(
        driver,
        roots,
        &batch,
        upgraded_roots,
        watcher,
        pending_root_watches,
        subindex_secs,
        plugin_name,
        shutdown_rx,
    )
    .await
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
    let mut interval = tokio::time::interval_at(Instant::now() + dur, dur);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

async fn setup_watcher_async(
    roots: Vec<ResolvedArchiveRoot>,
    tx: mpsc::Sender<PathBuf>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: String,
) -> (Option<RecommendedWatcher>, HashSet<i64>) {
    tokio::task::spawn_blocking(move || setup_watcher(&roots, tx, overflow_flag, &plugin_name))
        .await
        .unwrap_or_else(|_| (None, HashSet::new()))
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
    tx: mpsc::Sender<PathBuf>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: &str,
) -> (Option<RecommendedWatcher>, HashSet<i64>) {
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
            return (None, HashSet::new());
        }
    };

    let mut pending_root_watches = HashSet::new();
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
            }
        } else {
            watch_nearest_ancestor(&mut watcher, &root.root_path);
            pending_root_watches.insert(root.root_id);
        }
    }

    (Some(watcher), pending_root_watches)
}

async fn upgrade_pending_watches_async(
    watcher: &mut Option<RecommendedWatcher>,
    roots: &[ResolvedArchiveRoot],
    pending_root_watches: &mut HashSet<i64>,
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
            if !pending_owned.contains(&root.root_id) {
                continue;
            }
            if root.root_path.is_dir() {
                match w.watch(&root.root_path, RecursiveMode::Recursive) {
                    Ok(()) => {
                        pending_owned.remove(&root.root_id);
                        upgraded.insert(root.root_id);
                    }
                    Err(err) => {
                        log_structured(
                            "WARN",
                            &plugin_owned,
                            &format!(
                                "failed to upgrade watch for archive root '{}': {err}",
                                root.root_path.display()
                            ),
                        );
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
    pending_root_watches: &mut HashSet<i64>,
    subindex_secs: u64,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
) -> bool {
    use crate::index::scanner::SingleFileOutcome;

    let mut mutated = false;
    for path in paths {
        if *shutdown_rx.borrow() {
            return mutated;
        }
        let Some(root) = roots.iter().find(|r| path.starts_with(&r.root_path)) else {
            continue;
        };

        if path == &root.root_path {
            roots_needing_full_sweep.insert(root.root_id);
            if !tokio::fs::metadata(path).await.is_ok_and(|m| m.is_dir()) {
                pending_root_watches.insert(root.root_id);
                watch_deleted_root_ancestor_async(watcher, root.root_path.clone()).await;
            }
            continue;
        }

        match tokio::fs::metadata(path).await {
            Ok(meta) if meta.is_dir() => {
                roots_needing_full_sweep.insert(root.root_id);
            }
            Ok(_) => match index_single_file(driver, root, path, subindex_secs).await {
                Ok(
                    SingleFileOutcome::IndexedFull
                    | SingleFileOutcome::Appended
                    | SingleFileOutcome::Removed,
                ) => {
                    mutated = true;
                }
                Ok(SingleFileOutcome::Unchanged | SingleFileOutcome::EmptyOrNonMseed) => {}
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
                    Ok(Some(prev)) => {
                        if let Err(del_err) = driver.delete_file(prev.file.file_id).await {
                            log_structured(
                                "WARN",
                                plugin_name,
                                &format!(
                                    "failed to delete removed file '{}': {del_err}",
                                    path.display()
                                ),
                            );
                        } else {
                            mutated = true;
                        }
                    }
                    Ok(None) => {
                        // Missing path may be a deleted subdirectory whose child files are still indexed.
                        roots_needing_full_sweep.insert(root.root_id);
                    }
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

    for root_id in roots_needing_full_sweep {
        if *shutdown_rx.borrow() {
            return mutated;
        }
        if let Some(root) = roots.iter().find(|r| r.root_id == root_id) {
            match reconcile_archive_root_with_shutdown(
                driver,
                root,
                subindex_secs,
                Some(shutdown_rx),
            )
            .await
            {
                Ok(rep) => {
                    if rep.files_appended > 0 || rep.files_reindexed > 0 || rep.files_deleted > 0 {
                        mutated = true;
                    }
                }
                Err(err) => {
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
    }
    mutated
}
