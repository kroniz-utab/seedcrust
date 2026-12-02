use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crust_plugin_sdk::{ScopeFilter, ScopeRule, ScopedStation, log_structured};
use crust_recordstream::{RecordStream, StateFile, StateFileFormat};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tracing::{info, warn};

use crate::archive::ArchiveSet;
use crate::config::{ArchiverRunConfig, SyncMode};
use crate::error::CrustArcError;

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

/// Statistics returned when an archiving run finishes cleanly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArchiverSummary {
    pub records_received: u64,
    pub records_archived: u64,
    pub backfill_events: u64,
}

/// Run the standalone CLI archiver until `END` (dial-up/fetch) or `SIGINT`/`SIGTERM`.
pub async fn run_standalone(config: ArchiverRunConfig) -> Result<ArchiverSummary, CrustArcError> {
    let shutdown = Arc::new(Notify::new());
    let shutdown_sig = Arc::clone(&shutdown);
    tokio::spawn(async move {
        let _ = wait_for_termination_signal().await;
        shutdown_sig.notify_one();
    });
    run_archiver(config, None, shutdown).await
}

/// Core async waveform archiving loop shared by standalone CLI and CrustComP daemon modes.
pub async fn run_archiver(
    mut config: ArchiverRunConfig,
    mut control_rx: Option<mpsc::UnboundedReceiver<DaemonControlEvent>>,
    shutdown: Arc<Notify>,
) -> Result<ArchiverSummary, CrustArcError> {
    if config.archives.is_empty() {
        warn!("no archive output targets configured (-SDS/-BUD/-DLOG/-A)");
    }

    let mut archives = ArchiveSet::new(
        config.archives.clone(),
        config.buffer_blocks,
        config.idle_timeout_secs,
        config.overlap,
    )
    .with_max_open_files(config.max_open_files);
    let mut visibility = StationVisibility::from_config(&config);

    let mut stream = connect_with_state(&config).await?;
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
                    DaemonControlEvent::AssignStations { generation, stations } => {
                        if generation > visibility.fencing_generation {
                            visibility.fencing_generation = generation;
                            visibility.assigned_stations = Some(
                                stations.into_iter().map(|s| normalize_station_id(&s)).collect(),
                            );
                            log_structured(
                                "INFO",
                                "crustarc",
                                &format!("updated station assignment at generation {generation}"),
                            );
                        }
                    }
                    DaemonControlEvent::UnassignStations { generation, stations } => {
                        if generation > visibility.fencing_generation {
                            visibility.fencing_generation = generation;
                            let set = visibility.assigned_stations.get_or_insert_with(BTreeSet::new);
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
                    DaemonControlEvent::SetScope(rules) => {
                        match ScopeFilter::parse_rules(&rules) {
                            Ok(parsed) => {
                                visibility.scope_rules = parsed;
                                log_structured("INFO", "crustarc", "updated Scope rules");
                            }
                            Err(err) => {
                                warn!(error = %err, "ignoring invalid Scope rules");
                            }
                        }
                    }
                    DaemonControlEvent::Reload(new_cfg) => {
                        if let Err(err) = flush_and_save_state(
                            &mut archives,
                            &stream,
                            config.state_file.as_deref(),
                            config.state_format,
                        ) {
                            loop_err = Some(err);
                            break;
                        }
                        interval_packets = 0;
                        has_uncheckpointed_data = false;
                        last_checkpoint_at = TokioInstant::now();

                        let endpoint_changed = config.stream_config.endpoint != new_cfg.stream_config.endpoint
                            || config.stream_config.streams != new_cfg.stream_config.streams;
                        visibility.update_tags(&new_cfg);
                        if config.archives != new_cfg.archives
                            || config.buffer_blocks != new_cfg.buffer_blocks
                            || config.idle_timeout_secs != new_cfg.idle_timeout_secs
                            || config.max_open_files != new_cfg.max_open_files
                            || config.overlap != new_cfg.overlap
                        {
                            if let Err(err) = archives.shutdown() {
                                loop_err = Some(err);
                                break;
                            }
                            archives = ArchiveSet::new(
                                new_cfg.archives.clone(),
                                new_cfg.buffer_blocks,
                                new_cfg.idle_timeout_secs,
                                new_cfg.overlap,
                            )
                            .with_max_open_files(new_cfg.max_open_files);
                        }
                        config = *new_cfg;
                        if endpoint_changed {
                            match connect_with_state(&config).await {
                                Ok(new_stream) => stream = new_stream,
                                Err(err) => {
                                    loop_err = Some(err);
                                    break;
                                }
                            }
                        }
                        log_structured("INFO", "crustarc", "reloaded configuration");
                    }
                }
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
                            &stream,
                            config.state_file.as_deref(),
                            config.state_format,
                        ),
                        SyncMode::Buffered => flush_buffered_and_save_state(
                            &mut archives,
                            &stream,
                            config.state_file.as_deref(),
                            config.state_format,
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
            }
            next_res = stream.next_record() => {
                match next_res {
                    Err(err) => {
                        warn!(error = %err, "record stream error; flushing archives before exit");
                        loop_err = Some(err.into());
                        break;
                    }
                    Ok(None) => {
                        info!("stream reached END");
                        break;
                    }
                    Ok(Some(rec)) => {
                        let now = TokioInstant::now();
                        if !has_uncheckpointed_data && !archives.has_pending_data() {
                            last_checkpoint_at = now;
                        }
                        last_packet_at = now;
                        if config.state_file.is_some() {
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

                        if config.state_file.is_some() && config.state_interval > 0 {
                            interval_packets += 1;
                            if interval_packets >= config.state_interval {
                                interval_packets = 0;
                                match config.sync_mode {
                                    SyncMode::Strict => {
                                        if let Err(err) = flush_and_save_state(
                                            &mut archives,
                                            &stream,
                                            config.state_file.as_deref(),
                                            config.state_format,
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
                                            &stream,
                                            config.state_file.as_deref(),
                                            config.state_format,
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
                                                &stream,
                                                config.state_file.as_deref(),
                                                config.state_format,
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

    // Strict durability ordering on shutdown (including error exit):
    // flush + sync all open archive buffers -> close -> atomic State File save.
    let shutdown_res = archives.shutdown();
    let state_res: Result<(), CrustArcError> = if shutdown_res.is_ok() && save_state_on_exit {
        if let Some(state_path) = config.state_file.as_deref() {
            stream
                .save_state(state_path, config.state_format)
                .map_err(CrustArcError::from)
        } else {
            Ok(())
        }
    } else {
        Ok(())
    };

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
    summary.backfill_events = stream.backfill_events();

    Ok(summary)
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

    let mut stream_cfg = config.stream_config.clone();
    if let Some(state) = loaded_state.as_ref() {
        state.apply_to_streams(&mut stream_cfg.streams);
    }

    let mut stream = RecordStream::connect(stream_cfg).await?;
    if let Some(state) = loaded_state.as_ref() {
        stream.apply_state_file(state);
    }
    Ok(stream)
}

/// Strictly ordered durability flush:
/// 1. Write & 3-phase `sync_data` all buffered archive records to disk.
/// 2. Atomically persist State File (`.tmp` -> `write` -> `flush` -> `fsync` -> `rename`).
pub fn flush_and_save_state(
    archives: &mut ArchiveSet,
    stream: &RecordStream,
    state_file: Option<&Path>,
    state_format: StateFileFormat,
) -> Result<(), CrustArcError> {
    archives.flush_all(true)?;
    if let Some(path) = state_file {
        stream.save_state(path, state_format)?;
    }
    Ok(())
}

fn flush_buffered_and_save_state(
    archives: &mut ArchiveSet,
    stream: &RecordStream,
    state_file: Option<&Path>,
    state_format: StateFileFormat,
) -> Result<(), CrustArcError> {
    archives.flush_buffers()?;
    if let Some(path) = state_file {
        stream.save_state(path, state_format)?;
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
