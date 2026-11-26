use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::runtime::SharedState;
use crate::station::cache::StationCache;

const WATCH_CHANNEL_CAPACITY: usize = 256;
const WATCH_DEBOUNCE_MS: u64 = 200;
const WATCH_MAX_COALESCE_MS: u64 = 1000;

struct WatcherState {
    watcher: Option<RecommendedWatcher>,
    pending_upgrade: bool,
    watched_ancestor: Option<PathBuf>,
}

/// Spawn the non-blocking background `StationCache` watcher handling:
/// 1. Debounced `notify` recursive directory watches over `[inventory].inventory_dir` (with fixed
///    max coalesce deadline so continuous edits never starve cache rebuilds),
/// 2. Live config reloads via `reload_rx` (`on_reload`),
/// 3. Clean shutdown via `shutdown_rx`.
pub fn spawn_station_cache_watcher(
    plugin_name: String,
    base_dir: Option<PathBuf>,
    state: SharedState,
    cache: Arc<StationCache>,
    mut reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut inv_dir, mut cache_path, mut watch_enabled) =
            read_inventory_settings(&state, base_dir.as_deref(), &cache);

        let (mut event_tx, mut event_rx) = mpsc::channel::<()>(WATCH_CHANNEL_CAPACITY);
        let overflow_flag = Arc::new(AtomicBool::new(false));
        let mut watch_state = if watch_enabled {
            setup_watcher_async(
                inv_dir.clone(),
                event_tx.clone(),
                Arc::clone(&overflow_flag),
                plugin_name.clone(),
            )
            .await
        } else {
            WatcherState {
                watcher: None,
                pending_upgrade: false,
                watched_ancestor: None,
            }
        };

        let mut first_pending_at: Option<Instant> = None;
        let mut flush_deadline: Option<Instant> = None;
        let mut upgrade_interval = tokio::time::interval(Duration::from_secs(5));
        upgrade_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            if overflow_flag.load(Ordering::Acquire) && flush_deadline.is_none() {
                arm_flush_deadline(&mut first_pending_at, &mut flush_deadline);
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
                    overflow_flag.store(false, Ordering::Release);
                    if watch_state.pending_upgrade && watch_state.watcher.is_some() {
                        watch_state.pending_upgrade = upgrade_watch_async(
                            &mut watch_state.watcher,
                            &mut watch_state.watched_ancestor,
                            &inv_dir,
                            &plugin_name,
                        ).await;
                    }
                    rebuild_cache_blocking(&cache, &inv_dir, &cache_path, &plugin_name).await;
                }
                res = reload_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                    let (new_inv, new_cache_path, new_watch) =
                        read_inventory_settings(&state, base_dir.as_deref(), &cache);
                    inv_dir = new_inv;
                    cache_path = new_cache_path;
                    watch_enabled = new_watch;

                    first_pending_at = None;
                    flush_deadline = None;
                    overflow_flag.store(false, Ordering::Release);

                    let (tx, rx) = mpsc::channel::<()>(WATCH_CHANNEL_CAPACITY);
                    event_tx = tx;
                    event_rx = rx;
                    drop(watch_state.watcher.take());
                    watch_state = if watch_enabled {
                        setup_watcher_async(
                            inv_dir.clone(),
                            event_tx.clone(),
                            Arc::clone(&overflow_flag),
                            plugin_name.clone(),
                        )
                        .await
                    } else {
                        WatcherState {
                            watcher: None,
                            pending_upgrade: false,
                            watched_ancestor: None,
                        }
                    };

                    rebuild_cache_blocking(&cache, &inv_dir, &cache_path, &plugin_name).await;
                }
                maybe_ev = event_rx.recv() => {
                    if maybe_ev.is_some() {
                        arm_flush_deadline(&mut first_pending_at, &mut flush_deadline);
                    }
                }
                _ = upgrade_interval.tick(), if watch_state.pending_upgrade && watch_state.watcher.is_some() => {
                    watch_state.pending_upgrade = upgrade_watch_async(
                        &mut watch_state.watcher,
                        &mut watch_state.watched_ancestor,
                        &inv_dir,
                        &plugin_name,
                    ).await;
                    if !watch_state.pending_upgrade {
                        rebuild_cache_blocking(&cache, &inv_dir, &cache_path, &plugin_name).await;
                    }
                }
            }
        }

        drop(watch_state.watcher);
    })
}

fn arm_flush_deadline(
    first_pending_at: &mut Option<Instant>,
    flush_deadline: &mut Option<Instant>,
) {
    let now = Instant::now();
    let first = *first_pending_at.get_or_insert(now);
    let max_deadline = first + Duration::from_millis(WATCH_MAX_COALESCE_MS);
    let next_debounce = now + Duration::from_millis(WATCH_DEBOUNCE_MS);
    *flush_deadline = Some(next_debounce.min(max_deadline));
}

fn resolve_path(base_dir: Option<&Path>, raw: &str) -> PathBuf {
    let p = Path::new(raw.trim());
    if p.is_absolute() {
        p.to_path_buf()
    } else if let Some(base) = base_dir {
        base.join(p)
    } else {
        p.to_path_buf()
    }
}

fn read_inventory_settings(
    state: &SharedState,
    base_dir: Option<&Path>,
    cache: &StationCache,
) -> (PathBuf, PathBuf, bool) {
    let snap = state.snapshot();
    let inv_dir = if snap.config.inventory.inventory_dir.trim().is_empty() {
        cache
            .inventory_dir()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("etc/inventory"))
    } else {
        resolve_path(base_dir, &snap.config.inventory.inventory_dir)
    };
    let cache_path = if snap.config.inventory.cache_path.trim().is_empty() {
        cache
            .cache_path()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("var/cache/crust-fdsnws/station-cache.rkyv"))
    } else {
        resolve_path(base_dir, &snap.config.inventory.cache_path)
    };
    (inv_dir, cache_path, snap.config.inventory.watch_enabled)
}

async fn rebuild_cache_blocking(
    cache: &Arc<StationCache>,
    inv_dir: &Path,
    cache_path: &Path,
    plugin_name: &str,
) {
    let inv_owned = inv_dir.to_path_buf();
    let cache_owned = cache_path.to_path_buf();
    let cache_arc = Arc::clone(cache);
    let pname = plugin_name.to_string();

    let res = tokio::task::spawn_blocking(move || {
        let next = StationCache::build_from_dir(&inv_owned)?;
        if inv_owned.is_dir() || !next.networks.is_empty() {
            StationCache::save_atomic(&cache_owned, &next)?;
        }
        let (nets, stas, chans) = next.counts();
        let blobs = next.response_blobs.len();
        cache_arc.swap_normalized(next);
        Ok::<_, crate::station::cache::StationError>((nets, stas, chans, blobs))
    })
    .await;

    match res {
        Ok(Ok((nets, stas, chans, blobs))) => {
            log_structured(
                "INFO",
                &pname,
                &format!(
                    "rebuilt StationCache: networks={nets} stations={stas} channels={chans} unique_responses={blobs}"
                ),
            );
        }
        Ok(Err(err)) => {
            log_structured(
                "WARN",
                &pname,
                &format!("StationCache rebuild failed (keeping previous snapshot): {err}"),
            );
        }
        Err(err) => {
            log_structured(
                "WARN",
                &pname,
                &format!("StationCache rebuild task failed: {err}"),
            );
        }
    }
}

async fn setup_watcher_async(
    inv_dir: PathBuf,
    tx: mpsc::Sender<()>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: String,
) -> WatcherState {
    tokio::task::spawn_blocking(move || setup_watcher(&inv_dir, tx, overflow_flag, &plugin_name))
        .await
        .unwrap_or(WatcherState {
            watcher: None,
            pending_upgrade: false,
            watched_ancestor: None,
        })
}

fn watch_nearest_ancestor(watcher: &mut RecommendedWatcher, path: &Path) -> Option<PathBuf> {
    for ancestor in path.ancestors().skip(1) {
        if ancestor.is_dir() && watcher.watch(ancestor, RecursiveMode::NonRecursive).is_ok() {
            return Some(ancestor.to_path_buf());
        }
    }
    None
}

fn setup_watcher(
    inv_dir: &Path,
    tx: mpsc::Sender<()>,
    overflow_flag: Arc<AtomicBool>,
    plugin_name: &str,
) -> WatcherState {
    let mut watcher = match notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else {
            overflow_flag.store(true, Ordering::Release);
            let _ = tx.try_send(());
            return;
        };
        if matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
        ) {
            let ignores_only_dotfiles = !event.paths.is_empty()
                && event.paths.iter().all(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with('.'))
                });
            if !ignores_only_dotfiles && tx.try_send(()).is_err() {
                overflow_flag.store(true, Ordering::Release);
            }
        }
    }) {
        Ok(w) => w,
        Err(err) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!("failed to initialize inventory filesystem watcher: {err}"),
            );
            return WatcherState {
                watcher: None,
                pending_upgrade: false,
                watched_ancestor: None,
            };
        }
    };

    if inv_dir.is_dir() {
        if let Err(err) = watcher.watch(inv_dir, RecursiveMode::Recursive) {
            log_structured(
                "WARN",
                plugin_name,
                &format!(
                    "failed to watch inventory_dir '{}': {err}",
                    inv_dir.display()
                ),
            );
            return WatcherState {
                watcher: Some(watcher),
                pending_upgrade: true,
                watched_ancestor: None,
            };
        }
        WatcherState {
            watcher: Some(watcher),
            pending_upgrade: false,
            watched_ancestor: None,
        }
    } else {
        let ancestor = watch_nearest_ancestor(&mut watcher, inv_dir);
        WatcherState {
            watcher: Some(watcher),
            pending_upgrade: true,
            watched_ancestor: ancestor,
        }
    }
}

async fn upgrade_watch_async(
    watcher: &mut Option<RecommendedWatcher>,
    watched_ancestor: &mut Option<PathBuf>,
    inv_dir: &Path,
    plugin_name: &str,
) -> bool {
    let Some(mut w) = watcher.take() else {
        return false;
    };
    let mut anc_owned = watched_ancestor.take();
    let dir_owned = inv_dir.to_path_buf();
    let pname = plugin_name.to_string();

    let res = tokio::task::spawn_blocking(move || {
        let still_pending = if dir_owned.is_dir() {
            match w.watch(&dir_owned, RecursiveMode::Recursive) {
                Ok(()) => {
                    if let Some(anc) = anc_owned.take() {
                        let _ = w.unwatch(&anc);
                    }
                    false
                }
                Err(err) => {
                    log_structured(
                        "WARN",
                        &pname,
                        &format!(
                            "failed to upgrade watch for inventory_dir '{}': {err}",
                            dir_owned.display()
                        ),
                    );
                    true
                }
            }
        } else {
            if anc_owned.is_none() {
                anc_owned = watch_nearest_ancestor(&mut w, &dir_owned);
            }
            true
        };
        (w, anc_owned, still_pending)
    })
    .await;

    match res {
        Ok((w, anc, still_pending)) => {
            *watcher = Some(w);
            *watched_ancestor = anc;
            still_pending
        }
        Err(_) => true,
    }
}
