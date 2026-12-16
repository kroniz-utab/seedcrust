use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use notify::event::{ModifyKind, RenameMode};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;

use crate::index::driver::{AvailabilityIndexDriver, IndexError, IndexWrite, SpanExtension};
use crate::index::scanner::{
    FileWrite, PlannedWrites, ResolvedArchiveRoot, ScanSettings, commit_file_writes,
    delete_root_rows, files_under, has_hidden_segment, has_ignored_extension, normalized_rel_path,
    plan_single_file, reconcile_all, reconcile_root,
};
use crate::index::span_cache::AvailabilitySpanCache;
use crate::runtime::SharedState;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const WATCH_RETRY_MIN: Duration = Duration::from_millis(250);
const WATCH_RETRY_MAX: Duration = Duration::from_secs(5);
const URGENT_DEBOUNCE: Duration = Duration::from_millis(200); // ADR-0013 purge visibility

struct PathEvent {
    path: PathBuf,
    invalidates_watch: bool,
    /// A removal or rename, which must become visible without waiting for appends to go quiet.
    urgent: bool,
    arrived_at: Instant,
}

#[derive(Default)]
struct EventLoss {
    pending: AtomicBool,
    wake: Notify,
}

impl EventLoss {
    fn signal(&self) {
        self.pending.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}

#[derive(Clone)]
struct WatchEvents {
    tx: mpsc::Sender<PathEvent>,
    loss: Arc<EventLoss>,
    stopping: Arc<AtomicBool>,
}

impl WatchEvents {
    fn channel(capacity: usize, stopping: Arc<AtomicBool>) -> (Self, mpsc::Receiver<PathEvent>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Self {
                tx,
                loss: Arc::default(),
                stopping,
            },
            rx,
        )
    }

    fn submit(&self, event: notify::Result<Event>) {
        if self.stopping.load(Ordering::Acquire) {
            return;
        }
        let Ok(event) = event else {
            self.loss.signal();
            return;
        };
        if event.need_rescan() {
            self.loss.signal();
        }
        if !matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
        ) {
            return;
        }
        let arrived_at = Instant::now();
        let urgent = matches!(
            event.kind,
            EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        );
        for (position, path) in event.paths.into_iter().enumerate() {
            if self.stopping.load(Ordering::Acquire) {
                break;
            }
            let invalidates_watch = match event.kind {
                EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
                    true
                }
                EventKind::Modify(ModifyKind::Name(RenameMode::Both)) => position == 0,
                _ => false,
            };
            match self.tx.try_send(PathEvent {
                path,
                invalidates_watch,
                urgent,
                arrived_at,
            }) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.loss.signal();
                    break;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => break,
            }
        }
    }
}

#[derive(Default)]
struct PendingPaths {
    paths: HashMap<PathBuf, bool>,
    first: Option<Instant>,
    last: Option<Instant>,
    /// First urgent arrival, so a removal storm cannot keep postponing the flush.
    urgent: Option<Instant>,
}

impl PendingPaths {
    fn insert(&mut self, event: PathEvent) {
        self.first = Some(
            self.first
                .map_or(event.arrived_at, |first| first.min(event.arrived_at)),
        );
        self.last = Some(
            self.last
                .map_or(event.arrived_at, |last| last.max(event.arrived_at)),
        );
        if event.urgent {
            self.urgent = Some(
                self.urgent
                    .map_or(event.arrived_at, |first| first.min(event.arrived_at)),
            );
        }
        *self.paths.entry(event.path).or_default() |= event.invalidates_watch;
    }

    fn absorb_ready(&mut self, rx: &mut mpsc::Receiver<PathEvent>, capacity: usize) {
        // An expired event may have waited behind a scan. Batch the events already queued
        // with it while leaving room for the event loop to check its timers again.
        for _ in 0..rx.len() {
            if self.paths.len() == capacity {
                break;
            }
            let Ok(event) = rx.try_recv() else { break };
            self.insert(event);
        }
    }

    fn deadline(&self, settings: &IndexSettings) -> Option<Instant> {
        let deadline = (self.first? + settings.flush_max).min(self.last? + settings.debounce);
        let deadline = self.urgent.map_or(deadline, |first| {
            deadline.min(first + URGENT_DEBOUNCE.min(settings.debounce))
        });
        Some(if self.paths.len() == settings.queue_capacity {
            deadline.min(Instant::now())
        } else {
            deadline
        })
    }

    fn invalidates_root(&self, roots: &[ResolvedArchiveRoot]) -> bool {
        self.paths.iter().any(|(path, invalidates)| {
            *invalidates && roots.iter().any(|root| root.root_path.starts_with(path))
        })
    }
}

struct RetryPaths {
    paths: HashSet<PathBuf>,
    at: Instant,
    delay: Duration,
}

impl RetryPaths {
    fn new() -> Self {
        Self {
            paths: HashSet::new(),
            at: Instant::now(),
            delay: WATCH_RETRY_MIN,
        }
    }

    fn schedule(&mut self, paths: Vec<PathBuf>, events: &WatchEvents, capacity: usize) {
        if self.paths.is_empty() {
            self.at = Instant::now() + self.delay;
        }
        for path in paths {
            if self.paths.len() >= capacity && !self.paths.contains(&path) {
                events.loss.signal();
                break;
            }
            self.paths.insert(path);
        }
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
    queue_capacity: usize,
}

/// Roots still to (re-)watch; `true` once a failure was logged, so retries stay quiet.
type PendingWatches = HashMap<i64, bool>;

/// How `watch_root` registers a root subtree. Production registers the whole tree in one
/// recursive `notify` call; a test can register the children itself and collect the same
/// `PathNotFound` that `notify` returns when a child vanishes mid-walk.
#[doc(hidden)]
pub type RootWatchRegistration =
    Arc<dyn Fn(&mut RecommendedWatcher, &Path) -> notify::Result<()> + Send + Sync>;

fn recursive_registration() -> RootWatchRegistration {
    Arc::new(|watcher, path| watcher.watch(path, RecursiveMode::Recursive))
}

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
    reload_rx: watch::Receiver<u64>,
    shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    spawn_availability_indexer_with_root_registration(
        plugin_name,
        base_dir,
        state,
        driver,
        reload_rx,
        shutdown_rx,
        recursive_registration(),
    )
}

/// `spawn_availability_indexer` with a replaceable root registration call.
#[doc(hidden)]
pub fn spawn_availability_indexer_with_root_registration(
    plugin_name: String,
    base_dir: Option<PathBuf>,
    state: SharedState,
    driver: Arc<dyn AvailabilityIndexDriver>,
    reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
    root_registration: RootWatchRegistration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let stopping = Arc::new(AtomicBool::new(false));
        let mut indexer = Indexer {
            span_cache: ensure_span_cache(&state),
            settings: read_index_settings(&state, base_dir.as_deref()),
            plugin_name,
            base_dir,
            state,
            driver,
            shutdown_rx: shutdown_rx.clone(),
            root_registration,
        };
        let (events, event_rx) =
            WatchEvents::channel(indexer.settings.queue_capacity, Arc::clone(&stopping));
        let plugin_name = indexer.plugin_name.clone();
        let run = indexer.run(reload_rx, events, event_rx);
        tokio::pin!(run);
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                stopping.store(true, Ordering::Release);
                if tokio::time::timeout(SHUTDOWN_TIMEOUT, run).await.is_err() {
                    log_structured("WARN", &plugin_name, "availability indexer shutdown deadline expired");
                }
            }
            () = &mut run => {}
        }
    })
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    let _ = shutdown_rx.wait_for(|stop| *stop).await;
}

struct Indexer {
    plugin_name: String,
    base_dir: Option<PathBuf>,
    state: SharedState,
    driver: Arc<dyn AvailabilityIndexDriver>,
    span_cache: Arc<AvailabilitySpanCache>,
    settings: IndexSettings,
    shutdown_rx: watch::Receiver<bool>,
    root_registration: RootWatchRegistration,
}

/// Watch-side state that recovery, reload and shutdown replace together.
struct WatchState {
    events: WatchEvents,
    event_rx: mpsc::Receiver<PathEvent>,
    watcher: Option<RecommendedWatcher>,
    pending_root_watches: PendingWatches,
    pending: PendingPaths,
    retries: RetryPaths,
    watch_retry: Duration,
    watch_retry_at: Instant,
    recover_at: Instant,
}

impl Indexer {
    async fn run(
        &mut self,
        mut reload_rx: watch::Receiver<u64>,
        events: WatchEvents,
        event_rx: mpsc::Receiver<PathEvent>,
    ) {
        let (watcher, pending_root_watches) = register_watches(
            &self.settings,
            &events,
            &self.plugin_name,
            &self.root_registration,
        )
        .await;
        let mut w = WatchState {
            events,
            event_rx,
            watcher,
            pending_root_watches,
            pending: PendingPaths::default(),
            retries: RetryPaths::new(),
            watch_retry: WATCH_RETRY_MIN,
            watch_retry_at: Instant::now() + WATCH_RETRY_MIN,
            recover_at: Instant::now(),
        };

        if !*self.shutdown_rx.borrow() {
            match reconcile_all(
                &self.driver,
                &self.settings.roots,
                self.settings.first_scan,
                Some(&self.shutdown_rx),
            )
            .await
            {
                Ok(rep) => {
                    log_structured(
                        "INFO",
                        &self.plugin_name,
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
                    w.events.loss.signal();
                    log_structured(
                        "WARN",
                        &self.plugin_name,
                        &format!("availability startup reconciliation failed: {err}"),
                    );
                }
            }
            publish_snapshot(
                &self.state,
                &self.driver,
                &self.span_cache,
                &self.plugin_name,
                &self.shutdown_rx,
                true,
            )
            .await;
        }

        let mut sweep_interval = make_sweep_interval(self.settings.sweep_secs);
        let mut reload_open = true;

        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }

            let flush_deadline = w.pending.deadline(&self.settings);
            let recover = w.events.loss.pending.load(Ordering::Acquire);
            let retry_watch = self.settings.watch_enabled
                && (w.watcher.is_none() || !w.pending_root_watches.is_empty());

            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut self.shutdown_rx) => break,
                // Ready at most once per config version, so it cannot starve the arms below.
                res = reload_rx.changed(), if reload_open => {
                    if res.is_err() {
                        reload_open = false;
                        continue;
                    }
                    if !self.reload(&mut w, &mut sweep_interval).await {
                        break;
                    }
                }
                _ = tokio::time::sleep_until(w.recover_at),
                    if recover && w.pending.paths.len() < self.settings.queue_capacity =>
                {
                    self.recover(&mut w).await;
                }
                _ = tokio::time::sleep_until(flush_deadline.unwrap_or_else(Instant::now)),
                    if flush_deadline.is_some() =>
                {
                    w.pending.absorb_ready(&mut w.event_rx, self.settings.queue_capacity);
                    if w.pending.deadline(&self.settings).is_some_and(|at| at > Instant::now()) {
                        continue;
                    }
                    let batch = std::mem::take(&mut w.pending);
                    let invalidated = batch.invalidates_root(&self.settings.roots);
                    if invalidated {
                        w.events.loss.signal();
                    }
                    let mut result = process_changed_paths(
                        &self.driver, &self.settings.roots, batch.paths.into_keys(), self.settings.scan,
                        &self.plugin_name, Some(&self.shutdown_rx), !invalidated,
                    ).await;
                    schedule_failures(&mut result, &mut w.retries, &w.events, &self.settings, &self.plugin_name);
                    result.publish(&self.state, &self.driver, &self.span_cache, &self.plugin_name, &self.shutdown_rx).await;
                }
                _ = tokio::time::sleep_until(w.retries.at), if !w.retries.paths.is_empty() => {
                    let mut result = process_changed_paths(
                        &self.driver, &self.settings.roots, std::mem::take(&mut w.retries.paths), self.settings.scan,
                        &self.plugin_name, Some(&self.shutdown_rx), true,
                    ).await;
                    w.retries.delay = (w.retries.delay * 2).min(WATCH_RETRY_MAX);
                    schedule_failures(&mut result, &mut w.retries, &w.events, &self.settings, &self.plugin_name);
                    result.publish(&self.state, &self.driver, &self.span_cache, &self.plugin_name, &self.shutdown_rx).await;
                    if w.retries.paths.is_empty() {
                        w.retries.delay = WATCH_RETRY_MIN;
                    }
                }
                () = w.events.loss.wake.notified() => {}
                _ = tokio::time::sleep_until(w.watch_retry_at), if retry_watch => {
                    if w.watcher.is_none() {
                        w.events.loss.signal();
                    } else {
                        let upgraded = upgrade_pending_watches_async(
                            &mut w.watcher, &self.settings.roots, &mut w.pending_root_watches, &self.plugin_name,
                            &self.root_registration,
                        ).await;
                        let catch_up = !upgraded.is_empty();
                        if !reconcile_roots(
                            &self.driver, &self.settings.roots, upgraded, self.settings.scan, &self.plugin_name,
                            &self.shutdown_rx,
                        ).await {
                            w.events.loss.signal();
                        }
                        if catch_up {
                            publish_snapshot(&self.state, &self.driver, &self.span_cache, &self.plugin_name, &self.shutdown_rx, false).await;
                        }
                    }
                    w.watch_retry = (w.watch_retry * 2).min(WATCH_RETRY_MAX);
                    w.watch_retry_at = Instant::now() + w.watch_retry;
                }
                _ = sweep_interval.tick() => {
                    if self.settings.sweep_secs > 0 {
                        if let Err(err) = reconcile_all(
                            &self.driver, &self.settings.roots, self.settings.scan, Some(&self.shutdown_rx),
                        ).await {
                            log_structured(
                                "WARN", &self.plugin_name,
                                &format!("availability periodic sweep failed: {err}"),
                            );
                        }
                        publish_snapshot(&self.state, &self.driver, &self.span_cache, &self.plugin_name, &self.shutdown_rx, true).await;
                    } else {
                        publish_snapshot(&self.state, &self.driver, &self.span_cache, &self.plugin_name, &self.shutdown_rx, false).await;
                    }
                    // A sweep that overran its interval is due again at once. Take the queued
                    // events first, so an expired flush still runs ahead of it.
                    w.pending.absorb_ready(&mut w.event_rx, self.settings.queue_capacity);
                }
                Some(event) = w.event_rx.recv(), if w.pending.paths.len() < self.settings.queue_capacity => {
                    w.pending.insert(event);
                }
            }
        }

        self.shutdown_drain(&mut w).await;
    }

    async fn recover(&mut self, w: &mut WatchState) {
        w.pending
            .absorb_ready(&mut w.event_rx, self.settings.queue_capacity);
        // Take loss before registration so losses during recovery request another pass.
        w.events.loss.pending.swap(false, Ordering::AcqRel);
        drop(w.watcher.take());
        (w.watcher, w.pending_root_watches) = register_watches(
            &self.settings,
            &w.events,
            &self.plugin_name,
            &self.root_registration,
        )
        .await;
        w.watch_retry_at = Instant::now() + w.watch_retry;
        if self.settings.watch_enabled && w.watcher.is_none() {
            w.events.loss.signal();
            w.recover_at = w.watch_retry_at;
            w.watch_retry = (w.watch_retry * 2).min(WATCH_RETRY_MAX);
            return;
        }
        if let Err(err) = reconcile_all(
            &self.driver,
            &self.settings.roots,
            self.settings.scan,
            Some(&self.shutdown_rx),
        )
        .await
        {
            w.events.loss.signal();
            w.recover_at = Instant::now() + WATCH_RETRY_MAX;
            log_structured(
                "WARN",
                &self.plugin_name,
                &format!("availability watch recovery reconciliation failed: {err}"),
            );
        } else {
            // Under continuous overflow an immediate retry would starve every other arm.
            w.recover_at = Instant::now() + self.settings.flush_max;
        }
        publish_snapshot(
            &self.state,
            &self.driver,
            &self.span_cache,
            &self.plugin_name,
            &self.shutdown_rx,
            false,
        )
        .await;
    }

    /// Returns false when the loop must break (shutdown seen during the drain).
    async fn reload(
        &mut self,
        w: &mut WatchState,
        sweep_interval: &mut tokio::time::Interval,
    ) -> bool {
        w.event_rx.close();
        drop(w.watcher.take());
        drain_admitted(
            &self.driver,
            &self.settings,
            &self.plugin_name,
            &mut w.event_rx,
            &mut w.pending,
            &mut w.retries,
            Some(&self.shutdown_rx),
        )
        .await;
        if *self.shutdown_rx.borrow() {
            return false;
        }
        self.settings = read_index_settings(&self.state, self.base_dir.as_deref());
        *sweep_interval = make_sweep_interval(self.settings.sweep_secs);
        w.retries = RetryPaths::new();
        (w.events, w.event_rx) =
            WatchEvents::channel(self.settings.queue_capacity, Arc::clone(&w.events.stopping));
        (w.watcher, w.pending_root_watches) = register_watches(
            &self.settings,
            &w.events,
            &self.plugin_name,
            &self.root_registration,
        )
        .await;
        w.watch_retry = WATCH_RETRY_MIN;
        w.watch_retry_at = Instant::now() + w.watch_retry;
        w.recover_at = Instant::now();

        if let Err(err) = reconcile_all(
            &self.driver,
            &self.settings.roots,
            self.settings.first_scan,
            Some(&self.shutdown_rx),
        )
        .await
        {
            w.events.loss.signal();
            log_structured(
                "WARN",
                &self.plugin_name,
                &format!("availability reload reconciliation failed: {err}"),
            );
        }
        publish_snapshot(
            &self.state,
            &self.driver,
            &self.span_cache,
            &self.plugin_name,
            &self.shutdown_rx,
            true,
        )
        .await;
        true
    }

    async fn shutdown_drain(&mut self, w: &mut WatchState) {
        w.event_rx.close();
        drop(w.watcher.take());
        let deferred_sweep = drain_admitted(
            &self.driver,
            &self.settings,
            &self.plugin_name,
            &mut w.event_rx,
            &mut w.pending,
            &mut w.retries,
            Some(&self.shutdown_rx),
        )
        .await;
        if deferred_sweep || w.events.loss.pending.load(Ordering::Acquire) {
            log_structured(
                "WARN",
                &self.plugin_name,
                "availability watch recovery deferred to the next startup",
            );
        }
        let _ = self.driver.checkpoint().await;
    }
}

async fn drain_admitted(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    settings: &IndexSettings,
    plugin_name: &str,
    event_rx: &mut mpsc::Receiver<PathEvent>,
    pending: &mut PendingPaths,
    retries: &mut RetryPaths,
    stop: Option<&watch::Receiver<bool>>,
) -> bool {
    let mut deferred_sweep = false;
    loop {
        while pending.paths.len() < settings.queue_capacity {
            let Some(event) = event_rx.recv().await else {
                break;
            };
            pending.insert(event);
        }
        if pending.paths.is_empty() {
            break;
        }
        let result = process_changed_paths(
            driver,
            &settings.roots,
            std::mem::take(pending).paths.into_keys(),
            settings.scan,
            plugin_name,
            stop,
            false,
        )
        .await;
        deferred_sweep |= result.deferred_sweep;
        report_drain_errors(result, plugin_name);
    }
    if !retries.paths.is_empty() {
        let result = process_changed_paths(
            driver,
            &settings.roots,
            std::mem::take(&mut retries.paths),
            settings.scan,
            plugin_name,
            stop,
            false,
        )
        .await;
        deferred_sweep |= result.deferred_sweep;
        report_drain_errors(result, plugin_name);
    }
    deferred_sweep
}

fn report_drain_errors(result: FlushResult, plugin_name: &str) {
    for (paths, err) in result.errors {
        log_structured(
            "WARN",
            plugin_name,
            &format!("availability drain failed for {} paths: {err}", paths.len()),
        );
    }
}

async fn publish_snapshot(
    state: &SharedState,
    driver: &Arc<dyn AvailabilityIndexDriver>,
    span_cache: &AvailabilitySpanCache,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
    checkpoint: bool,
) {
    let mut stop = shutdown_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut stop) => {}
        () = async {
            if checkpoint {
                let _ = driver.checkpoint().await;
            }
            refresh_span_cache(state, driver, span_cache, plugin_name).await;
        } => {}
    }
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
        span_cache.clear();
        log_structured(
            "WARN",
            plugin_name,
            &format!("availability Span Snapshot refresh failed: {err}"),
        );
    }
}

fn read_index_settings(state: &SharedState, base_dir: Option<&Path>) -> IndexSettings {
    let snap = state.snapshot();
    let index = &snap.config.index;
    let first_scan = ScanSettings::first_scan(index);
    IndexSettings {
        roots: ResolvedArchiveRoot::from_configs(&snap.config.archives, base_dir),
        scan: ScanSettings {
            chunk_pause: Duration::ZERO,
            ..first_scan
        },
        first_scan,
        sweep_secs: index.sweep_interval_secs,
        watch_enabled: index.watch_enabled,
        debounce: Duration::from_millis(index.watch_debounce_ms),
        flush_max: Duration::from_millis(index.watch_flush_max_ms),
        queue_capacity: index
            .watch_queue_capacity
            .clamp(1, tokio::sync::Semaphore::MAX_PERMITS),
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

async fn register_watches(
    settings: &IndexSettings,
    events: &WatchEvents,
    plugin_name: &str,
    root_registration: &RootWatchRegistration,
) -> (Option<RecommendedWatcher>, PendingWatches) {
    if !settings.watch_enabled || events.stopping.load(Ordering::Acquire) {
        return (None, PendingWatches::new());
    }
    let roots = settings.roots.clone();
    let events = events.clone();
    let plugin_name = plugin_name.to_owned();
    let root_registration = Arc::clone(root_registration);
    tokio::task::spawn_blocking(move || {
        setup_watcher(&roots, events, &plugin_name, &root_registration)
    })
    .await
    .unwrap_or_default()
}

fn watch_nearest_ancestor(watcher: &mut impl Watcher, path: &Path) {
    for ancestor in path.ancestors().skip(1) {
        if ancestor.is_dir() {
            let _ = watcher.watch(ancestor, RecursiveMode::NonRecursive);
            break;
        }
    }
}

fn watch_root(
    watcher: &mut RecommendedWatcher,
    path: &Path,
    root_registration: &RootWatchRegistration,
) -> notify::Result<bool> {
    if !path.is_dir() {
        watch_nearest_ancestor(watcher, path);
        return Ok(false);
    }
    let result = root_registration(watcher, path);
    if result.as_ref().is_err_and(|err| match &err.kind {
        notify::ErrorKind::PathNotFound => true,
        notify::ErrorKind::Io(err) => err.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    }) {
        watch_nearest_ancestor(watcher, path);
    }
    result.map(|()| true)
}

fn setup_watcher(
    roots: &[ResolvedArchiveRoot],
    events: WatchEvents,
    plugin_name: &str,
    root_registration: &RootWatchRegistration,
) -> (Option<RecommendedWatcher>, PendingWatches) {
    let stopping = Arc::clone(&events.stopping);
    let mut watcher = match notify::recommended_watcher(move |event| events.submit(event)) {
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
        if stopping.load(Ordering::Acquire) {
            break;
        }
        match watch_root(&mut watcher, &root.root_path, root_registration) {
            Ok(true) => {}
            Ok(false) => {
                pending_root_watches.insert(root.root_id, false);
            }
            Err(err) => {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!(
                        "failed to watch archive root '{}': {err}",
                        root.root_path.display()
                    ),
                );
                if !matches!(err.kind, notify::ErrorKind::MaxFilesWatch) {
                    pending_root_watches.insert(root.root_id, true);
                }
            }
        }
    }

    (Some(watcher), pending_root_watches)
}

async fn upgrade_pending_watches_async(
    watcher: &mut Option<RecommendedWatcher>,
    roots: &[ResolvedArchiveRoot],
    pending_root_watches: &mut PendingWatches,
    plugin_name: &str,
    root_registration: &RootWatchRegistration,
) -> HashSet<i64> {
    let Some(mut w) = watcher.take() else {
        return HashSet::new();
    };
    let roots_owned = roots.to_vec();
    let mut pending_owned = std::mem::take(pending_root_watches);
    let plugin_owned = plugin_name.to_string();
    let registration = Arc::clone(root_registration);

    let res = tokio::task::spawn_blocking(move || {
        let mut upgraded = HashSet::new();
        for root in &roots_owned {
            if !pending_owned.contains_key(&root.root_id) {
                continue;
            }
            match watch_root(&mut w, &root.root_path, &registration) {
                Ok(true) => {
                    pending_owned.remove(&root.root_id);
                    upgraded.insert(root.root_id);
                }
                Ok(false) => {}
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

async fn process_changed_paths(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    paths: impl IntoIterator<Item = PathBuf>,
    scan: ScanSettings,
    plugin_name: &str,
    stop: Option<&watch::Receiver<bool>>,
    sweep: bool,
) -> FlushResult {
    let mut result = FlushResult::default();
    let mut writes = PlannedWrites::new(scan.budget());
    let mut written_keys = HashSet::new();
    let mut sweep_roots = HashSet::new();
    let mut missing = HashSet::new();
    for path in paths {
        let Some(root) = roots.iter().find(|r| path.starts_with(&r.root_path)) else {
            continue;
        };
        let Some(rel_path) = normalized_rel_path(root, &path) else {
            continue;
        };
        let key = (root.root_id, rel_path);
        if written_keys.contains(&key) {
            result
                .commit(driver, writes.take(), scan.subindex_secs)
                .await;
            written_keys.clear();
        }
        let write = if key.1.is_empty() {
            // A present root needs the walk. An absent or replaced root is purged in this batch,
            // so a shutdown drain can finish it without the sweep it cannot run.
            match tokio::fs::metadata(&path).await {
                Ok(meta) if meta.is_dir() => {
                    sweep_roots.insert(root.root_id);
                }
                Ok(_) => {
                    missing.insert(key);
                }
                Err(err) if path_is_absent(&err) => {
                    missing.insert(key);
                }
                Err(err) => result.errors.push((vec![path], err.into())),
            }
            continue;
        } else if has_hidden_segment(&key.1) {
            continue;
        } else {
            match tokio::fs::metadata(&path).await {
                Ok(meta) if meta.is_dir() => {
                    sweep_roots.insert(root.root_id);
                    continue;
                }
                Ok(_) if has_ignored_extension(&key.1) => continue,
                Ok(_) => plan_single_file(driver, root, &path, scan.subindex_secs)
                    .await
                    .map(|(_, write)| write),
                // A vanished ignored-extension path was not skipped: it may have been an
                // indexed directory, whose rows this batch must purge.
                Err(err) if path_is_absent(&err) => driver
                    .get_file_state(root.root_id, &key.1)
                    .await
                    .map(|state| {
                        if let Some(prev) = state {
                            Some(IndexWrite::Delete(prev.file.file_id))
                        } else {
                            missing.insert((root.root_id, key.1.clone()));
                            None
                        }
                    }),
                Err(_) if has_ignored_extension(&key.1) => continue,
                Err(err) => Err(err.into()),
            }
        };
        match write {
            Ok(Some(write)) => {
                let planned = FileWrite { root, path, write };
                if !writes.fits(&planned.write) {
                    result
                        .commit(driver, writes.take(), scan.subindex_secs)
                        .await;
                    written_keys.clear();
                }
                written_keys.insert(key);
                writes.push(planned);
                if writes.at_file_cap() {
                    result
                        .commit(driver, writes.take(), scan.subindex_secs)
                        .await;
                    written_keys.clear();
                }
            }
            Ok(None) => {}
            Err(err) => result.errors.push((vec![path], err)),
        }
    }
    result
        .commit(driver, writes.take(), scan.subindex_secs)
        .await;
    // Rows under a vanished directory or root need no disk walk, so shutdown drains delete them too.
    for (root_id, rel_dir) in missing {
        let Some(root) = roots.iter().find(|r| r.root_id == root_id) else {
            continue;
        };
        let root_wide = rel_dir.is_empty();
        let path = if root_wide {
            root.root_path.clone()
        } else {
            root.root_path.join(&rel_dir)
        };
        // Configured roots follow symlinks like the scanner's read_dir; nested entries keep its
        // symlink-skipping rule.
        let follow_links = root_wide;
        // Checked again right before the delete: a directory that is back keeps its rows.
        let deleted = match stat_path(&path, follow_links).await {
            Ok(meta) if meta.is_dir() => continue,
            Ok(_) => delete_missing_path(driver, root_id, &rel_dir, &path).await,
            Err(err) if path_is_absent(&err) => {
                delete_missing_path(driver, root_id, &rel_dir, &path).await
            }
            Err(err) => Err(err.into()),
        };
        match deleted {
            Ok(Some(0)) => {}
            // `None`: the root returned and its delete was abandoned; `Some`: rows were deleted.
            Ok(deleted) => {
                result.refresh_snapshot |= deleted.is_some();
                // The delete can wait on the write lock while the directory returns, and a
                // shutdown drain handles no event of that return.
                if stat_path(&path, follow_links)
                    .await
                    .is_ok_and(|meta| meta.is_dir())
                {
                    if root_wide {
                        // Walked below, or marked deferred when `stop` is set: a stopped repair
                        // leaves the rest to the next startup.
                        sweep_roots.insert(root_id);
                    } else {
                        result.reindex_dir(driver, root, path, scan).await;
                    }
                }
            }
            Err(err) => result.errors.push((vec![path], err)),
        }
    }
    // A delete planned while the file was missing can commit after the file returned, and a
    // shutdown drain handles no event of that return, so recheck each committed delete. One
    // pass: a delete planned by this recheck is not rechecked again.
    for (root, path) in std::mem::take(&mut result.deleted) {
        match tokio::fs::symlink_metadata(&path).await {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => continue,
            Err(err) if path_is_absent(&err) => continue,
            Err(err) => {
                result.errors.push((vec![path], err.into()));
                continue;
            }
        }
        match plan_single_file(driver, &root, &path, scan.subindex_secs).await {
            Ok((_, Some(write))) => {
                let writes = vec![FileWrite {
                    root: &root,
                    path,
                    write,
                }];
                result.commit(driver, writes, scan.subindex_secs).await;
            }
            Ok((_, None)) => {}
            Err(err) => result.errors.push((vec![path], err)),
        }
    }
    let Some(shutdown_rx) = stop.filter(|rx| sweep && !*rx.borrow()) else {
        result.deferred_sweep = !sweep_roots.is_empty();
        return result;
    };

    result.refresh_snapshot |= !sweep_roots.is_empty();
    result.recovery_failed =
        !reconcile_roots(driver, roots, sweep_roots, scan, plugin_name, shutdown_rx).await;
    result
}

/// Delete the rows of a missing path: every row of a configured root (empty `rel_dir`), or a
/// directory subtree. `None`: the root returned while its delete waited, and the delete was
/// abandoned.
async fn delete_missing_path(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root_id: i64,
    rel_dir: &str,
    path: &Path,
) -> Result<Option<u64>, IndexError> {
    if rel_dir.is_empty() {
        delete_root_rows(driver, root_id, path).await
    } else {
        driver.delete_files_under(root_id, rel_dir).await.map(Some)
    }
}

fn path_is_absent(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Configured roots are followed like the scanner's `read_dir`, so a root symlink to a
/// directory stays a directory; nested entries keep the scanner's symlink-skipping rule.
async fn stat_path(path: &Path, follow_links: bool) -> std::io::Result<std::fs::Metadata> {
    if follow_links {
        tokio::fs::metadata(path).await
    } else {
        tokio::fs::symlink_metadata(path).await
    }
}

fn schedule_failures(
    result: &mut FlushResult,
    retries: &mut RetryPaths,
    events: &WatchEvents,
    settings: &IndexSettings,
    plugin_name: &str,
) {
    for (paths, err) in result.errors.drain(..) {
        log_structured(
            "WARN",
            plugin_name,
            &format!(
                "incremental indexing failed for {} paths: {err}",
                paths.len()
            ),
        );
        if err.is_retryable() {
            retries.schedule(paths, events, settings.queue_capacity);
        }
    }
    if result.recovery_failed {
        events.loss.signal();
    }
}

#[derive(Default)]
struct FlushResult {
    extensions: HashMap<i64, SpanExtension>,
    refresh_snapshot: bool,
    recovery_failed: bool,
    /// A root needed a disk walk that was not run.
    deferred_sweep: bool,
    /// Paths whose committed file delete must be rechecked for a return.
    deleted: Vec<(ResolvedArchiveRoot, PathBuf)>,
    errors: Vec<(Vec<PathBuf>, IndexError)>,
}

impl FlushResult {
    async fn commit(
        &mut self,
        driver: &Arc<dyn AvailabilityIndexDriver>,
        writes: Vec<FileWrite<'_>>,
        subindex_secs: u64,
    ) {
        let extensions = writes
            .iter()
            .map(|file| match &file.write {
                IndexWrite::Append(update)
                    if update.new_sections.is_empty()
                        && update.extra_spans_for_last_section.is_empty() =>
                {
                    Some(update.extend_span.clone())
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        let count = writes.len();
        // A Delete carries no expected base, so it never replans as another write; any delete
        // absent from the failures has committed as a delete.
        let deletes: Vec<_> = writes
            .iter()
            .filter(|file| matches!(file.write, IndexWrite::Delete(_)))
            .map(|file| (file.root.clone(), file.path.clone()))
            .collect();
        let commit = commit_file_writes(driver, writes, subindex_secs).await;
        self.deleted.extend(deletes.into_iter().filter(|(_, path)| {
            !commit
                .failures
                .iter()
                .any(|(failed, _)| failed.contains(path))
        }));
        if count
            > commit
                .failures
                .iter()
                .map(|(paths, _)| paths.len())
                .sum::<usize>()
        {
            match extensions {
                Some(extensions) if !commit.replanned && commit.failures.is_empty() => {
                    self.extensions.extend(
                        extensions
                            .into_iter()
                            .flatten()
                            .map(|span| (span.span_id, span)),
                    );
                }
                _ => self.refresh_snapshot = true,
            }
        }
        self.errors.extend(commit.failures);
    }

    async fn reindex_dir(
        &mut self,
        driver: &Arc<dyn AvailabilityIndexDriver>,
        root: &ResolvedArchiveRoot,
        dir: PathBuf,
        scan: ScanSettings,
    ) {
        let files = match files_under(dir.clone()).await {
            Ok(files) => files,
            Err(err) => return self.errors.push((vec![dir], err)),
        };
        let mut writes = PlannedWrites::new(scan.budget());
        for path in files {
            match plan_single_file(driver, root, &path, scan.subindex_secs).await {
                Ok((_, Some(write))) => {
                    let planned = FileWrite {
                        root,
                        path: path.clone(),
                        write,
                    };
                    if !writes.fits(&planned.write) {
                        self.commit(driver, writes.take(), scan.subindex_secs).await;
                    }
                    writes.push(planned);
                    if writes.at_file_cap() {
                        self.commit(driver, writes.take(), scan.subindex_secs).await;
                    }
                }
                Ok((_, None)) => {}
                Err(err) => self.errors.push((vec![path.clone()], err)),
            }
        }
        self.commit(driver, writes.take(), scan.subindex_secs).await;
    }

    async fn publish(
        self,
        state: &SharedState,
        driver: &Arc<dyn AvailabilityIndexDriver>,
        span_cache: &AvailabilitySpanCache,
        plugin_name: &str,
        shutdown_rx: &watch::Receiver<bool>,
    ) {
        if *shutdown_rx.borrow() {
            return;
        }
        // Only known, committed span extensions can be applied without fetching new row IDs.
        if self.refresh_snapshot
            || (!self.extensions.is_empty() && !span_cache.extend_spans(&self.extensions))
        {
            publish_snapshot(state, driver, span_cache, plugin_name, shutdown_rx, false).await;
        }
    }
}

async fn reconcile_roots(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    root_ids: HashSet<i64>,
    scan: ScanSettings,
    plugin_name: &str,
    shutdown_rx: &watch::Receiver<bool>,
) -> bool {
    let mut success = true;
    for root_id in root_ids {
        if *shutdown_rx.borrow() {
            break;
        }
        if let Some(root) = roots.iter().find(|r| r.root_id == root_id)
            && let Err(err) = reconcile_root(driver, root, scan, Some(shutdown_rx)).await
        {
            success = false;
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
    success
}

#[cfg(test)]
mod tests {
    use super::*;
    use notify::event::Flag;

    #[test]
    fn pathless_rescan_event_signals_reconciliation() {
        let (events, _rx) = WatchEvents::channel(4, Arc::new(AtomicBool::new(false)));
        let event = Event::new(EventKind::Other).set_flag(Flag::Rescan);

        events.submit(Ok(event));

        assert!(events.loss.pending.load(Ordering::Acquire));
    }

    #[test]
    fn path_not_found_watch_error_signals_reconciliation() {
        let (events, _rx) = WatchEvents::channel(4, Arc::new(AtomicBool::new(false)));

        events.submit(Err(notify::Error::new(notify::ErrorKind::PathNotFound)));

        assert!(events.loss.pending.load(Ordering::Acquire));
    }

    #[test]
    fn full_event_queue_signals_recovery_without_blocking() {
        let (events, rx) = WatchEvents::channel(1, Arc::new(AtomicBool::new(false)));
        events.submit(Ok(Event::new(EventKind::Create(
            notify::event::CreateKind::File,
        ))
        .add_path(PathBuf::from("first"))));
        events.submit(Ok(Event::new(EventKind::Create(
            notify::event::CreateKind::File,
        ))
        .add_path(PathBuf::from("dropped"))));

        assert_eq!(rx.len(), 1);
        assert!(events.loss.pending.load(Ordering::Acquire));
    }

    #[test]
    fn a_removal_bounds_the_flush_deadline_while_appends_keep_arriving() {
        let settings = |debounce_ms| IndexSettings {
            roots: Vec::new(),
            scan: ScanSettings::first_scan(&Default::default()),
            first_scan: ScanSettings::first_scan(&Default::default()),
            sweep_secs: 0,
            watch_enabled: true,
            debounce: Duration::from_millis(debounce_ms),
            flush_max: Duration::from_secs(30),
            queue_capacity: 8,
        };
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut pending = PendingPaths::default();
        let mut push = |urgent, ms| {
            pending.insert(PathEvent {
                path: PathBuf::from(format!("{ms}")),
                invalidates_watch: false,
                urgent,
                arrived_at: at(ms),
            });
            (
                pending.deadline(&settings(2_000)).unwrap(),
                pending.deadline(&settings(50)).unwrap(),
            )
        };

        assert_eq!(push(false, 0), (at(2_000), at(50)));
        assert_eq!(push(true, 100).0, at(300));
        // Later removals and appends do not postpone it; a shorter debounce still wins.
        assert_eq!(push(true, 250), (at(300), at(150)));
        assert_eq!(push(false, 280).0, at(300));
    }

    struct DrainFixture {
        tmp: tempfile::TempDir,
        roots: Vec<ResolvedArchiveRoot>,
        driver: Arc<dyn AvailabilityIndexDriver>,
        settings: IndexSettings,
        url: String,
    }

    impl DrainFixture {
        /// One configured root per `(directory name, station)`; an empty station stays empty.
        async fn new(archives: &[(&str, &str)]) -> Self {
            use crate::config::{ArchiveConfig, IndexConfig};
            use crate::index::sql::SqlAvailabilityIndexDriver;

            let tmp = tempfile::TempDir::new().unwrap();
            let configs = archives
                .iter()
                .enumerate()
                .map(|(id, (dir, station))| {
                    let path = tmp.path().join(dir);
                    if !station.is_empty() {
                        write_station(&path, station);
                    }
                    ArchiveConfig {
                        name: format!("r{id}"),
                        layout: "sds".into(),
                        path: path.to_string_lossy().into_owned(),
                        template: String::new(),
                    }
                })
                .collect::<Vec<_>>();
            let url = format!("sqlite://{}", tmp.path().join("index.db").display());
            let config = IndexConfig {
                database_url: url.clone(),
                ..IndexConfig::default()
            };
            let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
                SqlAvailabilityIndexDriver::connect(&config, None)
                    .await
                    .unwrap(),
            );
            driver.ensure_schema().await.unwrap();
            let roots = ResolvedArchiveRoot::from_configs(&configs, None);
            let scan = ScanSettings::first_scan(&config);
            for root in &roots {
                reconcile_root(&driver, root, scan, None).await.unwrap();
            }
            let settings = IndexSettings {
                roots: roots.clone(),
                scan,
                first_scan: scan,
                sweep_secs: 0,
                watch_enabled: true,
                debounce: Duration::from_millis(10),
                flush_max: Duration::from_millis(100),
                queue_capacity: 8,
            };
            Self {
                tmp,
                roots,
                driver,
                settings,
                url,
            }
        }
    }

    fn write_station(root: &Path, station: &str) -> PathBuf {
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};

        let dir = root.join("2024/IU").join(station).join("LHZ.D");
        std::fs::create_dir_all(&dir).unwrap();
        let sid = SourceId::from_nslc("IU", station, "00", "LHZ").unwrap();
        let start = NsTime::parse_str("2024-01-01T00:00:00Z").unwrap();
        let mut opts = PackOptions::new(sid, start, 1.0);
        opts.encoding = Encoding::Int32;
        opts.record_len = 512;
        let record = pack_v2(&opts, SampleSlice::I32(&[0; 10])).unwrap().0;
        let path = dir.join(format!("IU.{station}.00.LHZ.D.2024.001"));
        std::fs::write(&path, record.concat()).unwrap();
        path
    }

    async fn stations(driver: &Arc<dyn AvailabilityIndexDriver>) -> HashSet<String> {
        use crate::index::driver::SpanQuery;

        driver
            .query_spans(&SpanQuery::default())
            .await
            .unwrap()
            .into_iter()
            .map(|span| span.station)
            .collect()
    }

    fn rename_event(path: &Path) -> Event {
        Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::From)))
            .add_path(path.to_path_buf())
    }

    /// Submit through the watcher callback's admission path and return the queued event.
    async fn admit(
        events: &WatchEvents,
        rx: &mut mpsc::Receiver<PathEvent>,
        event: Event,
    ) -> PathEvent {
        events.submit(Ok(event));
        rx.recv().await.unwrap()
    }

    async fn drain_events(fixture: &DrainFixture, paths: &[PathBuf]) -> bool {
        let (events, mut rx) = WatchEvents::channel(8, Arc::new(AtomicBool::new(false)));
        let mut pending = PendingPaths::default();
        for path in paths {
            pending.insert(admit(&events, &mut rx, rename_event(path)).await);
        }
        rx.close();
        let mut retries = RetryPaths::new();
        drain_admitted(
            &fixture.driver,
            &fixture.settings,
            "test",
            &mut rx,
            &mut pending,
            &mut retries,
            None,
        )
        .await
    }

    // A directory removal admitted through the watcher callback is drained before shutdown returns.
    #[tokio::test]
    async fn shutdown_drains_an_admitted_directory_removal() {
        let fixture = DrainFixture::new(&[("arch", "DRAIN")]).await;
        let day = fixture.roots[0].root_path.join("2024/IU/DRAIN");
        std::fs::rename(&day, fixture.tmp.path().join("drain-away")).unwrap();

        let deferred = drain_events(&fixture, std::slice::from_ref(&day)).await;

        assert!(!deferred, "the directory purge was deferred to a sweep");
        assert!(stations(&fixture.driver).await.is_empty());
    }

    // The root event was deferred to a sweep, and a shutdown drain cannot run that sweep.
    #[tokio::test]
    async fn shutdown_drains_an_admitted_root_removal() {
        let fixture = DrainFixture::new(&[("arch", "MOVED"), ("keep", "KEEP")]).await;
        let root = fixture.roots[0].root_path.clone();
        std::fs::rename(&root, fixture.tmp.path().join("arch-away")).unwrap();

        let deferred = drain_events(&fixture, std::slice::from_ref(&root)).await;

        assert!(!deferred, "the root purge was deferred to a sweep");
        assert_eq!(
            stations(&fixture.driver).await,
            HashSet::from(["KEEP".to_owned()]),
            "the purge was not scoped to the moved root"
        );
    }

    #[tokio::test]
    async fn a_root_returning_before_the_drain_keeps_its_rows() {
        let fixture = DrainFixture::new(&[("arch", "BACK")]).await;
        let root = fixture.roots[0].root_path.clone();
        let moved = fixture.tmp.path().join("arch-away");
        std::fs::rename(&root, &moved).unwrap();
        let (events, mut rx) = WatchEvents::channel(8, Arc::new(AtomicBool::new(false)));
        let mut pending = PendingPaths::default();
        pending.insert(admit(&events, &mut rx, rename_event(&root)).await);
        std::fs::rename(&moved, &root).unwrap();
        rx.close();

        let mut retries = RetryPaths::new();
        drain_admitted(
            &fixture.driver,
            &fixture.settings,
            "test",
            &mut rx,
            &mut pending,
            &mut retries,
            None,
        )
        .await;

        assert_eq!(
            stations(&fixture.driver).await,
            HashSet::from(["BACK".to_owned()])
        );
    }

    // The root-scoped delete waits on the writer lock while the root returns with a new file.
    // A drain runs no sweep, so it defers the walk: the rows stay until the next startup.
    #[tokio::test]
    async fn a_root_returning_during_its_purge_is_deferred_not_silently_dropped() {
        use sqlx::Connection;

        let fixture = DrainFixture::new(&[("arch", "BACK")]).await;
        let root = fixture.roots[0].root_path.clone();
        let moved = fixture.tmp.path().join("arch-away");
        std::fs::rename(&root, &moved).unwrap();
        let (events, mut rx) = WatchEvents::channel(8, Arc::new(AtomicBool::new(false)));
        let mut pending = PendingPaths::default();
        pending.insert(admit(&events, &mut rx, rename_event(&root)).await);
        rx.close();

        let mut locker = sqlx::SqliteConnection::connect(&fixture.url).await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut locker)
            .await
            .unwrap();
        let mut retries = RetryPaths::new();
        let (deferred, ()) = tokio::join!(
            drain_admitted(
                &fixture.driver,
                &fixture.settings,
                "test",
                &mut rx,
                &mut pending,
                &mut retries,
                None,
            ),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                write_station(&root, "NEXT");
                sqlx::query("ROLLBACK").execute(&mut locker).await.unwrap();
            }
        );

        assert!(
            deferred,
            "a drain that cannot walk the returned root must report the deferred sweep"
        );
        assert_eq!(
            stations(&fixture.driver).await,
            HashSet::from(["BACK".to_owned()]),
            "the abandoned purge must not have deleted the returned root's rows"
        );
    }

    // A root that returns after its root-wide delete was abandoned during shutdown is walked by
    // the drain, or marked deferred: it must never be silently dropped. The inline repair used to
    // return Ok immediately once `stop` was set, leaving the rows until the next startup.
    #[tokio::test]
    async fn a_root_returning_during_shutdown_is_repaired_or_deferred() {
        use sqlx::Connection;

        let fixture = DrainFixture::new(&[("arch", "BACK")]).await;
        let root = fixture.roots[0].root_path.clone();
        let moved = fixture.tmp.path().join("arch-away");
        std::fs::rename(&root, &moved).unwrap();
        let (events, mut rx) = WatchEvents::channel(8, Arc::new(AtomicBool::new(false)));
        let mut pending = PendingPaths::default();
        pending.insert(admit(&events, &mut rx, rename_event(&root)).await);
        rx.close();

        // Hold the root-wide delete, then return the root with a new file while it waits.
        let mut locker = sqlx::SqliteConnection::connect(&fixture.url).await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut locker)
            .await
            .unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut retries = RetryPaths::new();
        let drain = drain_admitted(
            &fixture.driver,
            &fixture.settings,
            "test",
            &mut rx,
            &mut pending,
            &mut retries,
            Some(&stop_rx),
        );
        tokio::pin!(drain);
        tokio::select! {
            _ = &mut drain => panic!("the root delete did not wait on the writer lock"),
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        write_station(&root, "NEXT");
        stop_tx.send(true).unwrap();
        sqlx::query("ROLLBACK").execute(&mut locker).await.unwrap();
        let deferred = drain.await;

        if !deferred {
            assert_eq!(
                stations(&fixture.driver).await,
                HashSet::from(["NEXT".to_owned()]),
                "a non-deferred drain must have walked the returned root"
            );
        }
        // Both outcomes are honest; the bug was a third one: neither walked nor deferred.
    }

    // watch_root and the scanner follow a configured root symlink, so its root event is a sweep.
    #[tokio::test]
    async fn a_symlink_root_resolving_to_a_directory_keeps_its_rows() {
        use crate::config::{ArchiveConfig, IndexConfig};
        use crate::index::sql::SqlAvailabilityIndexDriver;

        let tmp = tempfile::TempDir::new().unwrap();
        let real = tmp.path().join("real");
        write_station(&real, "BACK");
        let link = tmp.path().join("arch");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let config = IndexConfig::default();
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
            SqlAvailabilityIndexDriver::connect_in_memory()
                .await
                .unwrap(),
        );
        driver.ensure_schema().await.unwrap();
        let roots = ResolvedArchiveRoot::from_configs(
            &[ArchiveConfig {
                name: "a".into(),
                layout: "sds".into(),
                path: link.to_string_lossy().into_owned(),
                template: String::new(),
            }],
            None,
        );
        let scan = ScanSettings::first_scan(&config);
        reconcile_root(&driver, &roots[0], scan, None)
            .await
            .unwrap();
        assert_eq!(stations(&driver).await, HashSet::from(["BACK".to_owned()]));

        let (events, mut rx) = WatchEvents::channel(8, Arc::new(AtomicBool::new(false)));
        let mut pending = PendingPaths::default();
        pending.insert(admit(&events, &mut rx, rename_event(&link)).await);
        rx.close();
        let settings = IndexSettings {
            roots: roots.clone(),
            scan,
            first_scan: scan,
            sweep_secs: 0,
            watch_enabled: true,
            debounce: Duration::from_millis(10),
            flush_max: Duration::from_millis(100),
            queue_capacity: 8,
        };
        let mut retries = RetryPaths::new();
        let deferred = drain_admitted(
            &driver,
            &settings,
            "test",
            &mut rx,
            &mut pending,
            &mut retries,
            None,
        )
        .await;

        assert!(
            deferred,
            "a root symlink to a directory still needs the sweep"
        );
        assert_eq!(stations(&driver).await, HashSet::from(["BACK".to_owned()]));
    }

    // The prefix delete can wait on the writer lock long enough for the directory to return.
    #[tokio::test]
    async fn a_directory_returning_while_its_purge_waits_keeps_its_rows() {
        use crate::config::{ArchiveConfig, IndexConfig};
        use crate::index::driver::SpanQuery;
        use crate::index::sql::SqlAvailabilityIndexDriver;
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
        use sqlx::Connection;

        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("arch");
        let station = root.join("2024/IU/BACK");
        std::fs::create_dir_all(station.join("LHZ.D")).unwrap();
        let sid = SourceId::from_nslc("IU", "BACK", "00", "LHZ").unwrap();
        let start = NsTime::parse_str("2024-01-01T00:00:00Z").unwrap();
        let mut opts = PackOptions::new(sid, start, 1.0);
        opts.encoding = Encoding::Int32;
        opts.record_len = 512;
        let record = pack_v2(&opts, SampleSlice::I32(&[0; 10])).unwrap().0;
        std::fs::write(
            station.join("LHZ.D/IU.BACK.00.LHZ.D.2024.001"),
            record.concat(),
        )
        .unwrap();

        let url = format!("sqlite://{}", tmp.path().join("index.db").display());
        let config = IndexConfig {
            database_url: url.clone(),
            ..IndexConfig::default()
        };
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
            SqlAvailabilityIndexDriver::connect(&config, None)
                .await
                .unwrap(),
        );
        driver.ensure_schema().await.unwrap();
        let roots = ResolvedArchiveRoot::from_configs(
            &[ArchiveConfig {
                name: "a".into(),
                layout: "sds".into(),
                path: root.to_string_lossy().into_owned(),
                template: String::new(),
            }],
            None,
        );
        let scan = ScanSettings::first_scan(&config);
        reconcile_root(&driver, &roots[0], scan, None)
            .await
            .unwrap();

        let moved = tmp.path().join("moved");
        std::fs::rename(&station, &moved).unwrap();
        let mut locker = sqlx::SqliteConnection::connect(&url).await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut locker)
            .await
            .unwrap();
        // No shutdown receiver: the drain path, which runs no root walk.
        let (result, ()) = tokio::join!(
            process_changed_paths(&driver, &roots, [station.clone()], scan, "t", None, false),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                std::fs::rename(&moved, &station).unwrap();
                sqlx::query("ROLLBACK").execute(&mut locker).await.unwrap();
            }
        );

        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(result.refresh_snapshot, "the purge never removed rows");
        let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
        assert_eq!(spans.len(), 1, "returned directory lost its rows");
    }

    // A Delete planned while the file was missing commits after the file returned, and the
    // drain handles no event of that return, so the flush must repair the rows itself.
    #[tokio::test]
    async fn a_file_returning_before_its_delete_commits_keeps_its_rows() {
        assert_returning_file_keeps_its_rows(false).await;
    }

    #[tokio::test]
    async fn a_file_returning_before_its_delete_commits_keeps_its_rows_on_a_flush() {
        assert_returning_file_keeps_its_rows(true).await;
    }

    async fn assert_returning_file_keeps_its_rows(flush: bool) {
        use crate::config::{ArchiveConfig, IndexConfig};
        use crate::index::driver::{SectionWithFile, SpanQuery, SpanRecord};
        use crate::index::sql::SqlAvailabilityIndexDriver;
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};

        fn without_ids(mut span: SpanRecord) -> SpanRecord {
            span.span_id = 0;
            span.section_id = 0;
            span
        }

        fn without_ids_section(mut section: SectionWithFile) -> SectionWithFile {
            section.section.section_id = 0;
            section.section.file_id = 0;
            section
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("arch");
        let station = root.join("2024/IU/BACK");
        std::fs::create_dir_all(station.join("LHZ.D")).unwrap();
        let sid = SourceId::from_nslc("IU", "BACK", "00", "LHZ").unwrap();
        let start = NsTime::parse_str("2024-01-01T00:00:00Z").unwrap();
        let mut opts = PackOptions::new(sid, start, 1.0);
        opts.encoding = Encoding::Int32;
        opts.record_len = 512;
        let record = pack_v2(&opts, SampleSlice::I32(&[0; 10])).unwrap().0;
        let file = station.join("LHZ.D/IU.BACK.00.LHZ.D.2024.001");
        std::fs::write(&file, record.concat()).unwrap();

        let url = format!("sqlite://{}", tmp.path().join("index.db").display());
        let config = IndexConfig {
            database_url: url,
            ..IndexConfig::default()
        };
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
            SqlAvailabilityIndexDriver::connect(&config, None)
                .await
                .unwrap(),
        );
        driver.ensure_schema().await.unwrap();
        let roots = ResolvedArchiveRoot::from_configs(
            &[ArchiveConfig {
                name: "a".into(),
                layout: "sds".into(),
                path: root.to_string_lossy().into_owned(),
                template: String::new(),
            }],
            None,
        );
        let mut scan = ScanSettings::first_scan(&config);
        scan.batch_max_files = 2;
        reconcile_root(&driver, &roots[0], scan, None)
            .await
            .unwrap();
        let spans_before = driver.query_spans(&SpanQuery::default()).await.unwrap();
        let sections_before = driver.query_sections(&SpanQuery::default()).await.unwrap();
        assert_eq!(spans_before.len(), 1);
        assert_eq!(sections_before.len(), 1);

        let moved = tmp.path().join("moved");
        std::fs::rename(&file, &moved).unwrap();
        // The iterator resumes only after the delete was planned and restores the file before
        // the batch applies it, the gap a commit waiting on the writer lock covers.
        let mut restored = false;
        let paths = std::iter::once(file.clone()).chain(std::iter::from_fn(|| {
            assert!(!restored);
            std::fs::rename(&moved, &file).unwrap();
            restored = true;
            None::<PathBuf>
        }));
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let result =
            process_changed_paths(&driver, &roots, paths, scan, "t", Some(&shutdown_rx), flush)
                .await;
        assert!(restored && file.is_file());

        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(result.refresh_snapshot, "the delete never committed");
        let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
        let sections = driver.query_sections(&SpanQuery::default()).await.unwrap();
        assert_eq!(
            spans.into_iter().map(without_ids).collect::<Vec<_>>(),
            spans_before
                .into_iter()
                .map(without_ids)
                .collect::<Vec<_>>(),
            "returned file lost or changed its spans"
        );
        assert_eq!(
            sections
                .into_iter()
                .map(without_ids_section)
                .collect::<Vec<_>>(),
            sections_before
                .into_iter()
                .map(without_ids_section)
                .collect::<Vec<_>>(),
            "returned file lost or changed its sections"
        );
    }
}
