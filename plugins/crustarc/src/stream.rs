use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crust_plugin_sdk::{ScopeFilter, ScopeRule, ScopedStation, log_structured};
use crust_recordstream::{
    RecordStream, RecordStreamConfig, RecordStreamError, StateEntry, StateFile, StateFileFormat,
    StreamRecord,
};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tracing::{info, warn};

use crate::archive::{ArchiveLayout, ArchiveSet, STOP_SYNC_BUDGET};
use crate::config::{ArchiverRunConfig, SyncMode};
use crate::error::CrustArcError;
use crate::local_seedcrust;
use crate::retention::{PurgeReport, purge_archive_target, utc_today_yday};

/// At least two workers so the reader never starves behind the archive writer's blocking I/O.
fn worker_threads_for(cpus: usize) -> usize {
    cpus.max(2)
}

/// Multi-thread runtime shared by the daemon and standalone entry points.
pub fn build_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads_for(cpus))
        .enable_all()
        .build()
}

/// Wall-clock tick cadence for idle-FD eviction, idle tail flush, and bounded crash-sync intervals.
const MAINTENANCE_TICK_INTERVAL: Duration = Duration::from_millis(500);

/// Control events forwarded from CrustComP [`PluginRuntime`](crust_plugin_sdk::PluginRuntime) hooks.
#[derive(Debug)]
pub enum DaemonControlEvent {
    Reload(Box<ArchiverRunConfig>),
    AssignStations {
        generation: u64,
        stations: Vec<String>,
    },
    UnassignStations {
        generation: u64,
        stations: Vec<String>,
    },
    SetScope(Vec<String>),
    Shutdown,
}

#[derive(Default)]
struct StationVisibility {
    assigned_stations: Option<BTreeSet<String>>,
    fencing_generation: u64,
    scope_rules: Vec<ScopeRule>,
    station_tags: BTreeMap<String, Vec<String>>,
    default_tags: Vec<String>,
}

impl StationVisibility {
    /// Station assignment and `Scope` events; others are not for this type.
    fn apply(&mut self, evt: DaemonControlEvent) {
        match evt {
            DaemonControlEvent::AssignStations {
                generation,
                stations,
            } => {
                if generation > self.fencing_generation {
                    self.fencing_generation = generation;
                    self.assigned_stations = Some(
                        stations
                            .into_iter()
                            .map(|s| normalize_station_id(&s))
                            .collect(),
                    );
                    log_structured(
                        "INFO",
                        "crustarc",
                        &format!("updated station assignment at generation {generation}"),
                    );
                }
            }
            DaemonControlEvent::UnassignStations {
                generation,
                stations,
            } => {
                if generation > self.fencing_generation {
                    self.fencing_generation = generation;
                    let set = self.assigned_stations.get_or_insert_with(BTreeSet::new);
                    for s in stations {
                        set.remove(&normalize_station_id(&s));
                    }
                    log_structured(
                        "INFO",
                        "crustarc",
                        &format!("updated station unassignment at generation {generation}"),
                    );
                }
            }
            DaemonControlEvent::SetScope(rules) => match ScopeFilter::parse_rules(&rules) {
                Ok(parsed) => {
                    self.scope_rules = parsed;
                    log_structured("INFO", "crustarc", "updated Scope rules");
                }
                Err(err) => warn!(error = %err, "ignoring invalid Scope rules"),
            },
            DaemonControlEvent::Reload(_) | DaemonControlEvent::Shutdown => {}
        }
    }

    fn from_config(cfg: &ArchiverRunConfig) -> Self {
        Self {
            assigned_stations: None,
            fencing_generation: 0,
            scope_rules: Vec::new(),
            station_tags: cfg.station_tags.clone(),
            default_tags: cfg.default_tags.clone(),
        }
    }

    fn update_tags(&mut self, cfg: &ArchiverRunConfig) {
        self.station_tags = cfg.station_tags.clone();
        self.default_tags = cfg.default_tags.clone();
    }

    fn allows(&self, station_id: &str) -> bool {
        if let Some(assigned) = &self.assigned_stations
            && !assigned.contains(station_id)
        {
            return false;
        }
        if self.scope_rules.is_empty() {
            return true;
        }
        let (net, sta) = station_id
            .split_once('_')
            .or_else(|| station_id.split_once('.'))
            .unwrap_or(("", station_id));
        let tags = self
            .station_tags
            .get(station_id)
            .map(Vec::as_slice)
            .unwrap_or(&self.default_tags);
        let scoped = ScopedStation {
            network: net,
            station: sta,
            tags,
        };
        ScopeFilter::matches_parsed(&self.scope_rules, &scoped)
    }
}

fn normalize_station_id(raw: &str) -> String {
    raw.replace('.', "_")
}

struct InFlightPurge {
    cancel: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<Vec<PurgeReport>>,
}

#[derive(Default)]
struct PurgeScheduler {
    in_flight: Option<InFlightPurge>,
    last_sweep_day: Option<(i32, u16)>,
    pending_immediate_sweep: bool,
    warned_custom_targets: HashSet<PathBuf>,
}

impl PurgeScheduler {
    fn spawn_sweep(
        &mut self,
        config: &ArchiverRunConfig,
        archives: &ArchiveSet,
        today: (i32, u16),
    ) {
        if self.in_flight.is_some() || !config.has_retention_enabled() {
            return;
        }

        self.last_sweep_day = Some(today);

        let mut targets = Vec::new();
        for target in config.purge_targets() {
            if target.layout == ArchiveLayout::Custom {
                if self.warned_custom_targets.insert(target.base_dir.clone()) {
                    warn!(
                        archive_path = %target.base_dir.display(),
                        "archive retention does not support Custom layout; skipping target"
                    );
                }
                continue;
            }
            targets.push(target);
        }

        if targets.is_empty() {
            return;
        }

        let open_paths = archives.open_file_paths();
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_worker = Arc::clone(&cancel);

        let handle = tokio::task::spawn_blocking(move || {
            let mut reports = Vec::with_capacity(targets.len());
            for target in &targets {
                if cancel_worker.load(Ordering::Relaxed) {
                    break;
                }
                reports.push(purge_archive_target(
                    target,
                    today,
                    &open_paths,
                    &cancel_worker,
                ));
            }
            reports
        });

        self.in_flight = Some(InFlightPurge { cancel, handle });
    }

    fn on_in_flight_finished(
        &mut self,
        join_res: Result<Vec<PurgeReport>, tokio::task::JoinError>,
        config: &ArchiverRunConfig,
        archives: &ArchiveSet,
        today: (i32, u16),
    ) {
        self.in_flight = None;
        if let Err(err) = join_res {
            warn!(error = %err, "archive retention sweep task failed");
        }
        if self.pending_immediate_sweep {
            self.pending_immediate_sweep = false;
            if config.has_retention_enabled() {
                self.spawn_sweep(config, archives, today);
            }
        }
    }

    fn on_maintenance_tick(
        &mut self,
        config: &ArchiverRunConfig,
        archives: &ArchiveSet,
        today: (i32, u16),
    ) {
        // The clock was corrected backwards: the running sweep's cutoff may cover valid days.
        if self.last_sweep_day.is_some_and(|last| today < last) {
            self.cancel_in_flight();
        }
        if !config.has_retention_enabled() || self.in_flight.is_some() {
            return;
        }
        // Any other date, not only a later one: a clock corrected backwards must not stop the
        // daily sweep, and an extra sweep with an earlier date deletes nothing more.
        if self.pending_immediate_sweep || self.last_sweep_day != Some(today) {
            self.pending_immediate_sweep = false;
            self.spawn_sweep(config, archives, today);
        }
    }

    fn cancel_in_flight(&self) {
        if let Some(active) = &self.in_flight {
            active.cancel.store(true, Ordering::Relaxed);
        }
    }

    fn on_reload(
        &mut self,
        writer_targets_changed: bool,
        new_cfg: &ArchiverRunConfig,
        archives: &ArchiveSet,
        today: (i32, u16),
    ) {
        self.cancel_in_flight();
        if writer_targets_changed {
            self.warned_custom_targets.clear();
        } else {
            let active_custom: HashSet<PathBuf> = new_cfg
                .purge_targets()
                .into_iter()
                .filter(|t| t.layout == ArchiveLayout::Custom)
                .map(|t| t.base_dir)
                .collect();
            self.warned_custom_targets
                .retain(|p| active_custom.contains(p));
        }

        if new_cfg.has_retention_enabled() {
            if self.in_flight.is_some() {
                self.pending_immediate_sweep = true;
            } else {
                self.pending_immediate_sweep = false;
                self.spawn_sweep(new_cfg, archives, today);
            }
        } else {
            self.pending_immediate_sweep = false;
        }
    }

    async fn cancel_and_wait(&mut self) {
        if let Some(active) = self.in_flight.take() {
            active.cancel.store(true, Ordering::Relaxed);
            if let Err(err) = active.handle.await {
                warn!(error = %err, "archive retention sweep task failed during shutdown");
            }
        }
    }
}

async fn wait_in_flight_purge(
    in_flight: &mut Option<InFlightPurge>,
) -> Result<Vec<PurgeReport>, tokio::task::JoinError> {
    match in_flight {
        Some(active) => (&mut active.handle).await,
        None => std::future::pending().await,
    }
}

/// Statistics returned when an archiving run finishes cleanly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArchiverSummary {
    pub records_received: u64,
    pub records_archived: u64,
    pub backfill_events: u64,
}

/// A reader that waits this long on a full queue counts one `reader_blocked` event and warns once.
const QUEUE_BLOCK_WARN_AFTER: Duration = Duration::from_secs(1);

/// Reader -> writer queue item. The queue is ordered, so END or an error arrives after every
/// record that was read before it.
// `Record` is the hot variant; boxing it would cost an allocation per record.
#[allow(clippy::large_enum_variant)]
enum Queued {
    Record {
        rec: StreamRecord,
        /// The stream's own checkpoint entry for this record's station, as of this record.
        progress: Option<StateEntry>,
    },
    /// The stream adopted a different server ring epoch (checkpoints must be reset on mismatch).
    Epoch(String),
    End,
    Err(RecordStreamError),
    /// The reader obeyed `Reader::stop`; nothing follows.
    Stopped,
}

/// Process-wide count of reader blocks longer than `QUEUE_BLOCK_WARN_AFTER` (nothing is dropped).
static READER_BLOCKED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// See `READER_BLOCKED_TOTAL`.
pub fn reader_blocked_total() -> u64 {
    READER_BLOCKED_TOTAL.load(Ordering::Relaxed)
}

#[derive(Default)]
struct ReaderStats {
    backfill_events: AtomicU64,
}

/// Checkpoint built only from records the writer has consumed. The reader runs ahead of the
/// archive writer, so `RecordStream::save_state` would name records that are queued but not yet
/// archived; a crash would then skip them (ADR-0005: flush buffers, then state).
struct Checkpoint {
    wildcards: Vec<StateEntry>,
    progress: BTreeMap<String, StateEntry>,
    ring_epoch: Option<String>,
}

impl Checkpoint {
    fn from_stream(stream: &RecordStream) -> Self {
        Self {
            wildcards: stream.wildcard_state_entries(),
            progress: stream
                .stream_progress()
                .into_iter()
                .map(|p| {
                    let e = StateEntry {
                        station_id: p.station_id.clone(),
                        sequence: Some(p.last_seq),
                        timestamp: p.last_timestamp,
                    };
                    (p.station_id, e)
                })
                .collect(),
            ring_epoch: stream.ring_epoch().map(str::to_owned),
        }
    }

    /// Mirrors `RecordStream::adopt_server_epoch`: a changed epoch drops every watermark.
    fn adopt_epoch(&mut self, new: String) {
        if self
            .ring_epoch
            .replace(new.clone())
            .is_some_and(|old| old != new)
        {
            self.progress.clear();
            for w in &mut self.wildcards {
                w.sequence = Some(0);
                w.timestamp = None;
            }
        }
    }

    fn save(&self, path: &Path, format: StateFileFormat) -> Result<(), CrustArcError> {
        let mut state = StateFile::new(
            self.wildcards
                .iter()
                .chain(self.progress.values())
                .cloned()
                .collect(),
        );
        state.ring_epoch = self.ring_epoch.clone();
        Ok(state.write_atomic(path, format)?)
    }
}

struct Reader {
    rx: mpsc::Receiver<Queued>,
    task: tokio::task::JoinHandle<()>,
    stats: Arc<ReaderStats>,
    stop: Arc<Notify>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Move `stream` into its own task feeding a bounded queue. The reader keeps draining SHM / the
/// socket while the writer is busy; when the queue is full it blocks (the ring is the backstop).
fn spawn_reader(stream: RecordStream, queue_records: usize) -> (Checkpoint, Reader) {
    let checkpoint = Checkpoint::from_stream(&stream);
    let (tx, rx) = mpsc::channel(queue_records.max(1));
    let stats = Arc::new(ReaderStats::default());
    let stop = Arc::new(Notify::new());
    let task = tokio::spawn(read_loop(
        stream,
        tx,
        Arc::clone(&stats),
        Arc::clone(&stop),
        queue_records,
    ));
    (
        checkpoint,
        Reader {
            rx,
            task,
            stats,
            stop,
        },
    )
}

async fn read_loop(
    mut stream: RecordStream,
    tx: mpsc::Sender<Queued>,
    stats: Arc<ReaderStats>,
    stop: Arc<Notify>,
    queue_records: usize,
) {
    let mut epoch = stream.ring_epoch().map(str::to_owned);
    loop {
        let res = tokio::select! {
            biased;
            _ = stop.notified() => {
                enqueue(&tx, Queued::Stopped, queue_records).await;
                return;
            }
            res = stream.next_record() => res,
        };
        stats
            .backfill_events
            .store(stream.backfill_events(), Ordering::Relaxed);
        let item = match res {
            Ok(Some(rec)) => {
                // The epoch probe runs inside `next_record`, before the record it precedes.
                if let Some(new) = stream.ring_epoch()
                    && epoch.as_deref() != Some(new)
                {
                    epoch = Some(new.to_owned());
                    if !enqueue(&tx, Queued::Epoch(new.to_owned()), queue_records).await {
                        return;
                    }
                }
                let progress = stream.progress_entry(&rec.station_id);
                Queued::Record { rec, progress }
            }
            Ok(None) => Queued::End,
            Err(e) => Queued::Err(e),
        };
        let last = !matches!(item, Queued::Record { .. });
        if !enqueue(&tx, item, queue_records).await || last {
            return;
        }
    }
}

/// `false` when the writer is gone. Blocks while the queue is full; one WARN per blocked episode.
async fn enqueue(tx: &mpsc::Sender<Queued>, item: Queued, queue_records: usize) -> bool {
    let permit = match tx.try_reserve() {
        Ok(p) => p,
        Err(mpsc::error::TrySendError::Closed(())) => return false,
        Err(mpsc::error::TrySendError::Full(())) => {
            let since = TokioInstant::now();
            let mut warned = false;
            let permit = loop {
                match tokio::time::timeout(QUEUE_BLOCK_WARN_AFTER, tx.reserve()).await {
                    Ok(Ok(p)) => break p,
                    Ok(Err(_)) => return false,
                    Err(_) if !warned => {
                        warned = true;
                        let total = READER_BLOCKED_TOTAL.fetch_add(1, Ordering::Relaxed) + 1;
                        // Blocking loses nothing: the ring still holds what we are not reading.
                        warn!(
                            kind = "reader_blocked",
                            queue_records,
                            total,
                            "archive writer is slow; reader blocked on a full queue"
                        );
                    }
                    Err(_) => {}
                }
            };
            if warned {
                info!(
                    blocked_secs = since.elapsed().as_secs_f64(),
                    "archive queue has room again; reader resumed"
                );
            }
            permit
        }
    };
    permit.send(item);
    true
}

/// Writer-side part of a reload. The caller reconnects if the endpoint changed.
fn apply_reload(
    config: &mut ArchiverRunConfig,
    new_cfg: ArchiverRunConfig,
    archives: &mut ArchiveSet,
    visibility: &mut StationVisibility,
    purge_scheduler: &mut PurgeScheduler,
    stop: &Arc<AtomicBool>,
    stop_budget: Duration,
) -> Result<(), CrustArcError> {
    let writer_targets_changed =
        !crate::archive::same_writer_targets(&config.archives, &new_cfg.archives);
    visibility.update_tags(&new_cfg);
    if writer_targets_changed
        || config.buffer_blocks != new_cfg.buffer_blocks
        || config.idle_timeout_secs != new_cfg.idle_timeout_secs
        || config.max_open_files != new_cfg.max_open_files
        || config.overlap != new_cfg.overlap
    {
        archives.shutdown()?;
        *archives = ArchiveSet::new(
            new_cfg.archives.clone(),
            new_cfg.buffer_blocks,
            new_cfg.idle_timeout_secs,
            new_cfg.overlap,
        )
        .with_max_open_files(new_cfg.max_open_files)
        .with_stop_flag(Arc::clone(stop))
        .with_stop_budget(stop_budget);
    }
    *config = new_cfg;
    purge_scheduler.on_reload(writer_targets_changed, config, archives, utc_today_yday());
    Ok(())
}

#[allow(clippy::large_enum_variant)] // one value at a time, never stored
enum Connect {
    Done(Result<RecordStream, CrustArcError>),
    /// The pending connection was dropped; the caller connects again with this config.
    Reload(Box<ArchiverRunConfig>),
    Stop,
}

/// Connect, staying responsive to control events: the wait and back-off have no time limit.
async fn connect_or_control(
    config: &ArchiverRunConfig,
    control_rx: &mut Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
    shutdown: &Notify,
    visibility: &mut StationVisibility,
) -> Connect {
    let connect = connect_with_state(config);
    tokio::pin!(connect);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.notified() => return Connect::Stop,
            evt = recv_control_event(control_rx) => match evt {
                None | Some(DaemonControlEvent::Shutdown) => return Connect::Stop,
                Some(DaemonControlEvent::Reload(new_cfg)) => return Connect::Reload(new_cfg),
                Some(other) => visibility.apply(other),
            },
            res = &mut connect => return Connect::Done(res),
        }
    }
}

/// Run the standalone CLI archiver until `END` (dial-up/fetch) or `SIGINT`/`SIGTERM`.
pub async fn run_standalone(config: ArchiverRunConfig) -> Result<ArchiverSummary, CrustArcError> {
    let shutdown = Arc::new(Notify::new());
    let stop = Arc::new(AtomicBool::new(false));
    stop_on(
        wait_for_termination_signal(),
        Arc::clone(&stop),
        Arc::clone(&shutdown),
    );
    run_archiver_with_stop(config, None, shutdown, stop).await
}

/// Once `term` completes, sets `stop` and then wakes the archiver through `shutdown`.
fn stop_on(
    term: impl std::future::Future<Output = ()> + Send + 'static,
    stop: Arc<AtomicBool>,
    shutdown: Arc<Notify>,
) {
    tokio::spawn(async move {
        term.await;
        stop.store(true, Ordering::SeqCst);
        shutdown.notify_one();
    });
}

/// Core async waveform archiving loop shared by standalone CLI and CrustComP daemon modes.
pub async fn run_archiver(
    config: ArchiverRunConfig,
    control_rx: Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
    shutdown: Arc<Notify>,
) -> Result<ArchiverSummary, CrustArcError> {
    run_archiver_with_stop(
        config,
        control_rx,
        shutdown,
        Arc::new(AtomicBool::new(false)),
    )
    .await
}

/// [`run_archiver`] with a `stop` flag the caller sets, before notifying `shutdown`, so a
/// checkpoint already syncing archive files finishes them concurrently (#126) instead of one at
/// a time. Between stops checkpoints sync serially.
pub async fn run_archiver_with_stop(
    config: ArchiverRunConfig,
    control_rx: Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
    shutdown: Arc<Notify>,
    stop: Arc<AtomicBool>,
) -> Result<ArchiverSummary, CrustArcError> {
    run_archiver_with_stop_budget(config, control_rx, shutdown, stop, STOP_SYNC_BUDGET).await
}

/// [`run_archiver_with_stop`] with the stop sync budget as a test seam.
#[doc(hidden)]
pub async fn run_archiver_with_stop_budget(
    mut config: ArchiverRunConfig,
    mut control_rx: Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
    shutdown: Arc<Notify>,
    stop: Arc<AtomicBool>,
    stop_budget: Duration,
) -> Result<ArchiverSummary, CrustArcError> {
    if config.archives.is_empty() {
        warn!("no archive output targets configured (-SDS/-BUD/-DLOG/-A)");
    }

    let mut visibility = StationVisibility::from_config(&config);

    // The initial connect retries forever while the server is unreachable.
    let stream = loop {
        match connect_or_control(&config, &mut control_rx, &shutdown, &mut visibility).await {
            Connect::Done(res) => break res?,
            Connect::Reload(new_cfg) => {
                visibility.update_tags(&new_cfg);
                config = *new_cfg;
                log_structured("INFO", "crustarc", "reloaded configuration");
            }
            Connect::Stop => {
                info!("crustarc shutdown requested during startup");
                return Ok(ArchiverSummary::default());
            }
        }
    };
    let mut archives = ArchiveSet::new(
        config.archives.clone(),
        config.buffer_blocks,
        config.idle_timeout_secs,
        config.overlap,
    )
    .with_max_open_files(config.max_open_files)
    .with_stop_flag(Arc::clone(&stop))
    .with_stop_budget(stop_budget);
    let (mut checkpoint, mut reader) = spawn_reader(stream, config.queue_records);
    // The State File `checkpoint` belongs to. A reload that changes the source must not move the
    // old source's checkpoint into the new source's file: this changes only with the reader.
    let mut state_target = (config.state_file.clone(), config.state_format);
    let mut reconnect_pending = false;
    let mut summary = ArchiverSummary::default();
    let mut interval_packets: u64 = 0;
    let start_now = TokioInstant::now();
    let mut last_packet_at = start_now;
    let mut last_checkpoint_at = start_now;
    let mut has_uncheckpointed_data = false;
    let mut loop_err: Option<CrustArcError> = None;
    let mut save_state_on_exit = true;

    let mut maintenance_tick = tokio::time::interval_at(
        start_now + MAINTENANCE_TICK_INTERVAL,
        MAINTENANCE_TICK_INTERVAL,
    );
    maintenance_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut purge_scheduler = PurgeScheduler::default();
    if config.has_retention_enabled() {
        purge_scheduler.spawn_sweep(&config, &archives, utc_today_yday());
    }

    loop {
        tokio::select! {
            biased;

            _ = shutdown.notified() => {
                info!("crustarc shutdown requested");
                break;
            }
            maybe_evt = recv_control_event(&mut control_rx) => {
                let Some(evt) = maybe_evt else {
                    break;
                };
                match evt {
                    DaemonControlEvent::Shutdown => {
                        info!("crustarc received control Shutdown");
                        break;
                    }
                    other @ (DaemonControlEvent::AssignStations { .. }
                    | DaemonControlEvent::UnassignStations { .. }
                    | DaemonControlEvent::SetScope(_)) => visibility.apply(other),
                    DaemonControlEvent::Reload(new_cfg) => {
                        purge_scheduler.cancel_in_flight();
                        if let Err(err) = flush_and_save_state(
                            &mut archives,
                            &checkpoint,
                            state_target.0.as_deref(),
                            state_target.1,
                        ) {
                            loop_err = Some(err);
                            break;
                        }
                        interval_packets = 0;
                        has_uncheckpointed_data = false;
                        last_checkpoint_at = TokioInstant::now();

                        let endpoint_changed = config.stream_config.endpoint != new_cfg.stream_config.endpoint
                            || config.stream_config.streams != new_cfg.stream_config.streams;
                        if let Err(err) = apply_reload(
                            &mut config,
                            *new_cfg,
                            &mut archives,
                            &mut visibility,
                            &mut purge_scheduler,
                            &stop,
                            stop_budget,
                        ) {
                            loop_err = Some(err);
                            break;
                        }
                        if !endpoint_changed && !reconnect_pending {
                            state_target = (config.state_file.clone(), config.state_format);
                        }
                        if endpoint_changed {
                            reconnect_pending = true;
                            // Let the old reader finish what it queued; the writer reconnects from
                            // the resulting checkpoint when `Queued::Stopped` arrives.
                            reader.stop.notify_one();
                        }
                        log_structured("INFO", "crustarc", "reloaded configuration");
                    }
                }
            }
            join_res = wait_in_flight_purge(&mut purge_scheduler.in_flight) => {
                purge_scheduler.on_in_flight_finished(
                    join_res,
                    &config,
                    &archives,
                    utc_today_yday(),
                );
            }
            _ = maintenance_tick.tick() => {
                if let Err(err) = archives.close_idle_at(std::time::Instant::now()) {
                    loop_err = Some(err);
                    break;
                }
                let now = TokioInstant::now();
                let has_pending = has_uncheckpointed_data || archives.has_pending_data();
                let idle_due = config.idle_flush_secs > 0
                    && has_pending
                    && now.saturating_duration_since(last_packet_at)
                        >= Duration::from_secs(config.idle_flush_secs);
                let sync_due = config.sync_interval_secs > 0
                    && has_pending
                    && now.saturating_duration_since(last_checkpoint_at)
                        >= Duration::from_secs(config.sync_interval_secs);
                if idle_due || sync_due {
                    let res = match config.sync_mode {
                        SyncMode::Periodic | SyncMode::Strict => flush_and_save_state(
                            &mut archives,
                            &checkpoint,
                            state_target.0.as_deref(),
                            state_target.1,
                        ),
                        SyncMode::Buffered => flush_buffered_and_save_state(
                            &mut archives,
                            &checkpoint,
                            state_target.0.as_deref(),
                            state_target.1,
                        ),
                    };
                    if let Err(err) = res {
                        loop_err = Some(err);
                        break;
                    }
                    interval_packets = 0;
                    has_uncheckpointed_data = false;
                    last_checkpoint_at = now;
                }
                purge_scheduler.on_maintenance_tick(&config, &archives, utc_today_yday());
            }
            next_res = reader.rx.recv() => {
                match next_res {
                    None => {
                        loop_err = Some(CrustArcError::Config("stream reader task ended unexpectedly".into()));
                        break;
                    }
                    Some(Queued::Epoch(new)) => checkpoint.adopt_epoch(new),
                    Some(Queued::Stopped) => {
                        // Endpoint changed on reload: everything the old reader queued is archived,
                        // so checkpoint it and reconnect from there (no loss, no replay).
                        if let Err(err) = flush_and_save_state(
                            &mut archives,
                            &checkpoint,
                            state_target.0.as_deref(),
                            state_target.1,
                        ) {
                            loop_err = Some(err);
                            break;
                        }
                        // Reconnect can block forever on an unreachable endpoint.
                        let reconnect = loop {
                            match connect_or_control(&config, &mut control_rx, &shutdown, &mut visibility).await {
                                Connect::Done(res) => break Some(res),
                                Connect::Stop => break None,
                                Connect::Reload(new_cfg) => {
                                    if let Err(err) = apply_reload(
                                        &mut config,
                                        *new_cfg,
                                        &mut archives,
                                        &mut visibility,
                                        &mut purge_scheduler,
                                        &stop,
                                        stop_budget,
                                    ) {
                                        break Some(Err(err));
                                    }
                                    log_structured("INFO", "crustarc", "reloaded configuration");
                                }
                            }
                        };
                        match reconnect {
                            None => {
                                info!("crustarc shutdown requested during reconnect");
                                break;
                            }
                            Some(Ok(new_stream)) => {
                                // The exit path counts the reader that is current when the loop ends.
                                summary.backfill_events +=
                                    reader.stats.backfill_events.load(Ordering::Relaxed);
                                (checkpoint, reader) = spawn_reader(new_stream, config.queue_records);
                                state_target = (config.state_file.clone(), config.state_format);
                                reconnect_pending = false;
                            }
                            Some(Err(err)) => {
                                loop_err = Some(err);
                                break;
                            }
                        }
                    }
                    Some(Queued::Err(err)) => {
                        warn!(error = %err, "record stream error; flushing archives before exit");
                        loop_err = Some(err.into());
                        break;
                    }
                    Some(Queued::End) => {
                        info!("stream reached END");
                        break;
                    }
                    Some(Queued::Record { rec, progress }) => {
                        let now = TokioInstant::now();
                        if !has_uncheckpointed_data && !archives.has_pending_data() {
                            last_checkpoint_at = now;
                        }
                        last_packet_at = now;
                        if state_target.0.is_some() {
                            has_uncheckpointed_data = true;
                        }

                        summary.records_received = summary.records_received.saturating_add(1);
                        if config.print_packets > 0 {
                            info!(
                                station = %rec.station_id,
                                seq = rec.envelope.sequence,
                                source_id = %rec.envelope.source_id,
                                len = rec.envelope.record.len(),
                                "received waveform packet"
                            );
                        }

                        if visibility.allows(&rec.station_id) && !archives.is_empty() {
                            match archives.archive_record(&rec.envelope.record) {
                                Ok(true) => {
                                    summary.records_archived = summary.records_archived.saturating_add(1);
                                }
                                Ok(false) => {}
                                Err(err) => {
                                    warn!(
                                        error = %err,
                                        "archive write failed; flushing previously buffered records before exit"
                                    );
                                    save_state_on_exit = false;
                                    loop_err = Some(err);
                                    break;
                                }
                            }
                        }

                        // Only now, with the record archived (or filtered out), may a checkpoint name it.
                        if let Some(entry) = progress {
                            checkpoint.progress.insert(entry.station_id.clone(), entry);
                        }

                        if state_target.0.is_some() && config.state_interval > 0 {
                            interval_packets += 1;
                            if interval_packets >= config.state_interval {
                                interval_packets = 0;
                                match config.sync_mode {
                                    SyncMode::Strict => {
                                        if let Err(err) = flush_and_save_state(
                                            &mut archives,
                                            &checkpoint,
                                            state_target.0.as_deref(),
                                            state_target.1,
                                        ) {
                                            loop_err = Some(err);
                                            break;
                                        }
                                        has_uncheckpointed_data = false;
                                        last_checkpoint_at = TokioInstant::now();
                                    }
                                    SyncMode::Buffered => {
                                        if let Err(err) = flush_buffered_and_save_state(
                                            &mut archives,
                                            &checkpoint,
                                            state_target.0.as_deref(),
                                            state_target.1,
                                        ) {
                                            loop_err = Some(err);
                                            break;
                                        }
                                        has_uncheckpointed_data = false;
                                        last_checkpoint_at = TokioInstant::now();
                                    }
                                    SyncMode::Periodic => {
                                        let now = TokioInstant::now();
                                        let sync_due = config.sync_interval_secs == 0
                                            || now.saturating_duration_since(last_checkpoint_at)
                                                >= Duration::from_secs(config.sync_interval_secs);
                                        if sync_due {
                                            if let Err(err) = flush_and_save_state(
                                                &mut archives,
                                                &checkpoint,
                                                state_target.0.as_deref(),
                                                state_target.1,
                                            ) {
                                                loop_err = Some(err);
                                                break;
                                            }
                                            has_uncheckpointed_data = false;
                                            last_checkpoint_at = now;
                                        } else if let Err(err) = archives.flush_buffers() {
                                            loop_err = Some(err);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    purge_scheduler.cancel_and_wait().await;

    // Strict durability ordering on shutdown (including error exit):
    // flush + sync all open archive buffers -> close -> atomic State File save.
    let shutdown_res = archives.shutdown();
    // A sync that failed earlier may succeed on retry (Linux reports a writeback error only once
    // per fd), so the State File must not advance past records that may be lost.
    let state_res: Result<(), CrustArcError> =
        if shutdown_res.is_ok() && archives.may_save_state_on_exit(save_state_on_exit) {
            if let Some(state_path) = state_target.0.as_deref() {
                checkpoint.save(state_path, state_target.1)
            } else {
                Ok(())
            }
        } else {
            Ok(())
        };

    // Out of stop budget: unsynced records stay in the page cache and the State File stays at the
    // last checkpoint (the guard above), so the next start re-reads them. Exit 0, one warning.
    let mut unsynced = None;
    let mut absorb = |res: Result<(), CrustArcError>| match res {
        Err(CrustArcError::StopBudgetExceeded { unsynced: n }) => {
            unsynced = unsynced.max(Some(n));
            Ok(())
        }
        other => other,
    };
    let loop_err = loop_err.and_then(|err| absorb(Err(err)).err());
    let shutdown_res = absorb(shutdown_res);
    if let Some(unsynced) = unsynced {
        warn!(
            unsynced,
            "stop sync budget exceeded; State File not advanced"
        );
    }

    if let Some(err) = loop_err {
        if let Err(ref shutdown_err) = shutdown_res {
            warn!(error = %shutdown_err, "archive shutdown failed during error exit");
        }
        if let Err(ref state_err) = state_res {
            warn!(error = %state_err, "state file save failed during error exit");
        }
        return Err(err);
    }

    shutdown_res?;
    state_res?;
    summary.backfill_events += reader.stats.backfill_events.load(Ordering::Relaxed);

    Ok(summary)
}

/// Cap on SHM payload buffered while a backfill runs, on top of the archive queue.
const MAX_BACKFILL_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// The recordstream config for this run: the archive queue depth bounds the backfill SHM
/// buffer by records, plus a fixed payload cap. Shared by the daemon, the CLI and reload.
pub fn reader_config(config: &ArchiverRunConfig) -> RecordStreamConfig {
    let mut stream_cfg = config.stream_config.clone();
    stream_cfg.max_backfill_buffer_records = config.queue_records;
    stream_cfg.max_backfill_buffer_bytes = MAX_BACKFILL_BUFFER_BYTES;
    stream_cfg
}

async fn connect_with_state(config: &ArchiverRunConfig) -> Result<RecordStream, CrustArcError> {
    let loaded_state = match config.state_file.as_deref() {
        Some(path) => match StateFile::load(path)? {
            Some((state, warnings)) => {
                for w in warnings {
                    warn!(
                        line = w.line_number,
                        detail = %w.message,
                        path = %path.display(),
                        "non-fatal state file parse warning"
                    );
                }
                Some(state)
            }
            None => None,
        },
        None => None,
    };

    let mut stream_cfg = reader_config(config);
    if let Some(state) = loaded_state.as_ref() {
        state.apply_to_streams(&mut stream_cfg.streams);
    }

    let mut stream = local_seedcrust::open(
        "crustarc",
        stream_cfg.endpoint.clone(),
        config.local_seedcrust.as_ref(),
        local_seedcrust::Timing::default(),
        |_| {},
        |endpoint| {
            let mut cfg = stream_cfg.clone();
            cfg.endpoint = endpoint;
            RecordStream::connect(cfg)
        },
    )
    .await?;
    if let Some(state) = loaded_state.as_ref() {
        stream.apply_state_file(state);
    }
    Ok(stream)
}

/// Strictly ordered durability flush:
/// 1. Write & 3-phase `sync_data` all buffered archive records to disk.
/// 2. Atomically persist State File (`.tmp` -> `write` -> `flush` -> `fsync` -> `rename`).
fn flush_and_save_state(
    archives: &mut ArchiveSet,
    checkpoint: &Checkpoint,
    state_file: Option<&Path>,
    state_format: StateFileFormat,
) -> Result<(), CrustArcError> {
    archives.flush_all(true)?;
    if let Some(path) = state_file {
        checkpoint.save(path, state_format)?;
    }
    Ok(())
}

fn flush_buffered_and_save_state(
    archives: &mut ArchiveSet,
    checkpoint: &Checkpoint,
    state_file: Option<&Path>,
    state_format: StateFileFormat,
) -> Result<(), CrustArcError> {
    archives.flush_buffers()?;
    if let Some(path) = state_file {
        checkpoint.save(path, state_format)?;
    }
    Ok(())
}

async fn recv_control_event(
    rx: &mut Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
) -> Option<DaemonControlEvent> {
    match rx {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let sigterm = signal(SignalKind::terminate());
        let sigint = signal(SignalKind::interrupt());
        match (sigterm, sigint) {
            (Ok(mut t), Ok(mut i)) => {
                tokio::select! {
                    _ = t.recv() => {}
                    _ = i.recv() => {}
                }
            }
            _ => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_keeps_two_workers_on_a_single_cpu_host() {
        assert_eq!(worker_threads_for(1), 2);
        assert_eq!(worker_threads_for(8), 8);
    }

    #[test]
    fn ring_reset_checkpoints_wildcards_at_zero_not_none() {
        let wild = |seq| StateEntry {
            station_id: "*".into(),
            sequence: seq,
            timestamp: Some("t".into()),
        };
        let mut cp = Checkpoint {
            wildcards: vec![wild(Some(500))],
            progress: BTreeMap::from([("XX_A".to_string(), wild(Some(500)))]),
            ring_epoch: Some("e1".into()),
        };
        cp.adopt_epoch("e2".into());
        // `None` would make a restart skip the backfill of the new ring.
        assert_eq!(cp.wildcards[0].sequence, Some(0));
        assert_eq!(cp.wildcards[0].timestamp, None);
        assert!(cp.progress.is_empty());
        assert_eq!(cp.ring_epoch.as_deref(), Some("e2"));
    }

    /// A termination signal must set the stop flag before it wakes the archiver (#126).
    #[tokio::test]
    async fn termination_signal_sets_the_stop_flag_and_wakes_the_archiver() {
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(Notify::new());
        stop_on(async {}, Arc::clone(&stop), Arc::clone(&shutdown));
        tokio::time::timeout(std::time::Duration::from_secs(5), shutdown.notified())
            .await
            .expect("archiver not woken");
        assert!(stop.load(Ordering::SeqCst));
    }

    struct Sweeps {
        config: ArchiverRunConfig,
        archives: ArchiveSet,
        scheduler: PurgeScheduler,
        _dir: tempfile::TempDir,
    }

    impl Sweeps {
        fn new(retention_days: u64) -> Self {
            let dir = tempfile::TempDir::new().unwrap();
            let sds = dir.path().to_string_lossy().into_owned();
            let mode = crate::cli::parse_args(["crustarc", "-SDS", &sds, "localhost:18000"]);
            let Ok(crate::cli::CliMode::Standalone(mut config)) = mode else {
                panic!("expected a standalone config");
            };
            config.retention_days = retention_days;
            let archives = ArchiveSet::new(config.archives.clone(), 0, 300, config.overlap);
            Self {
                config: *config,
                archives,
                scheduler: PurgeScheduler::default(),
                _dir: dir,
            }
        }

        /// One maintenance tick on the given UTC date; `true` if it started a sweep.
        fn tick(&mut self, today: (i32, u16)) -> bool {
            let idle = self.scheduler.in_flight.is_none();
            self.scheduler
                .on_maintenance_tick(&self.config, &self.archives, today);
            idle && self.scheduler.in_flight.is_some()
        }

        async fn finish(&mut self, today: (i32, u16)) {
            let res = wait_in_flight_purge(&mut self.scheduler.in_flight).await;
            self.scheduler
                .on_in_flight_finished(res, &self.config, &self.archives, today);
        }
    }

    #[tokio::test]
    async fn sweeps_once_per_utc_day() {
        let mut s = Sweeps::new(2);
        assert!(s.tick((2026, 365)), "no sweep yet: catch up");
        s.finish((2026, 365)).await;
        assert!(!s.tick((2026, 365)), "same date");
        assert!(s.tick((2027, 1)), "new date");
        s.finish((2027, 1)).await;
        assert!(!s.tick((2027, 1)), "same date");
    }

    #[tokio::test]
    async fn a_corrected_clock_stops_the_wrong_sweep_and_restores_the_daily_one() {
        let mut s = Sweeps::new(2);
        assert!(s.tick((2027, 100)), "clock a year ahead");
        s.tick((2026, 100));
        let running = s.scheduler.in_flight.as_ref().unwrap();
        assert!(
            running.cancel.load(Ordering::Relaxed),
            "it deletes by a cutoff in the future"
        );
        s.finish((2026, 100)).await;
        assert!(s.tick((2026, 100)));
        s.finish((2026, 100)).await;
        assert!(!s.tick((2026, 100)), "same date");
        assert!(s.tick((2026, 101)), "daily again");
    }

    #[tokio::test]
    async fn a_reload_during_a_sweep_restarts_it_unless_retention_is_off() {
        for (days, restarts) in [(3, true), (0, false)] {
            let mut s = Sweeps::new(2);
            assert!(s.tick((2026, 100)));
            s.config.retention_days = days;
            s.scheduler
                .on_reload(false, &s.config, &s.archives, (2026, 100));
            let running = s.scheduler.in_flight.as_ref().unwrap();
            assert!(running.cancel.load(Ordering::Relaxed));
            s.finish((2026, 100)).await;
            assert_eq!(s.scheduler.in_flight.is_some(), restarts, "days={days}");
        }
    }

    #[tokio::test]
    async fn sweep_still_running_at_midnight_is_followed_by_the_next_one() {
        let mut s = Sweeps::new(2);
        assert!(s.tick((2026, 100)));
        assert!(!s.tick((2026, 101)), "never two sweeps at once");
        s.finish((2026, 101)).await;
        assert!(s.tick((2026, 101)), "overdue sweep starts");
    }

    #[tokio::test]
    async fn disabled_retention_never_sweeps() {
        let mut s = Sweeps::new(0);
        assert!(!s.tick((2026, 100)));
        assert!(!s.tick((2026, 101)));

        let mut s = Sweeps::new(2);
        assert!(s.tick((2026, 100)));
        s.finish((2026, 100)).await;
        s.config.retention_days = 0;
        assert!(!s.tick((2026, 101)), "disabled by a reload");
    }
}
