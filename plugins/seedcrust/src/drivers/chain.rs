use std::path::PathBuf;
use std::time::Duration;

use crust_plugin_sdk::log_structured;
use crust_recordstream::{
    BackoffPolicy, BackoffState, ProtocolPreference, RecordStream, RecordStreamConfig, StateFile,
    StateFileFormat, StreamEndpoint, TlsClientOptions, parse_stream_uri,
};
use crust_slink_proto::{AuthCredentials, StreamConfig};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::ChainDriverConfig;
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

/// Native `chain` Driver cascading from an upstream SeedLink v3.1/v4.0 server via
/// `crust-recordstream`, with State File recovery, TLS/auth, and exponential backoff.
pub struct ChainDriver {
    cfg: ChainDriverConfig,
    stop_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl ChainDriver {
    pub fn new(cfg: ChainDriverConfig) -> Self {
        Self {
            cfg,
            stop_tx: None,
            task: None,
        }
    }
}

impl Driver for ChainDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn start(
        &mut self,
        tx: mpsc::Sender<IngestedPacket>,
    ) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let cfg = self.cfg.clone();
            let driver_name = cfg.name.clone();

            let mut rs_cfg = build_recordstream_config(&cfg)?;
            let state_path =
                (!cfg.state_file.trim().is_empty()).then(|| PathBuf::from(cfg.state_file.trim()));
            let state_fmt = if cfg.state_format.eq_ignore_ascii_case("legacy") {
                StateFileFormat::Legacy
            } else {
                StateFileFormat::V2
            };

            let task = tokio::spawn(async move {
                if let Some(sp) = &state_path
                    && let Ok(Some((sf, _))) = StateFile::load(sp)
                {
                    sf.apply_to_streams(&mut rs_cfg.streams);
                }

                let mut backoff = BackoffState::new(rs_cfg.backoff);
                let mut saver = state_path.map(|path| StateSaver::new(path, state_fmt));
                let mut last_save = Instant::now();
                let save_interval = Duration::from_secs(30);

                // One pass per `RecordStream`: it reconnects by itself, but not after `END`.
                loop {
                    let mut stream = loop {
                        if *stop_rx.borrow() {
                            return;
                        }
                        match tokio::select! {
                            res = RecordStream::connect(rs_cfg.clone()) => Some(res),
                            _ = stop_rx.changed() => None,
                        } {
                            Some(Ok(rs)) => break rs,
                            Some(Err(err)) => {
                                let delay = backoff.next_delay();
                                log_structured(
                                    "WARN",
                                    "seedcrust",
                                    &format!(
                                        "chain driver '{driver_name}' connect error: {err}; retrying in {} ms",
                                        delay.as_millis()
                                    ),
                                );
                                tokio::select! {
                                    _ = tokio::time::sleep(delay) => {}
                                    _ = stop_rx.changed() => return,
                                }
                            }
                            None => return,
                        }
                    };

                    let ended = loop {
                        tokio::select! {
                            changed = stop_rx.changed() => {
                                if changed.is_err() || *stop_rx.borrow() {
                                    break false;
                                }
                            }
                            rec_res = stream.next_record() => {
                                match rec_res {
                                    Ok(Some(rec)) => {
                                        backoff.reset();
                                        let pkt = IngestedPacket {
                                            raw_mseed: rec.envelope.record,
                                            driver_name: driver_name.clone(),
                                        };
                                        if tx.send(pkt).await.is_err() {
                                            break false;
                                        }
                                        if let Some(sv) = &mut saver
                                            && last_save.elapsed() >= save_interval
                                            && !sv.is_busy()
                                        {
                                            sv.spawn(stream.state_file());
                                            last_save = Instant::now();
                                        }
                                    }
                                    Ok(None) => break true,
                                    Err(err) => {
                                        log_structured(
                                            "WARN",
                                            "seedcrust",
                                            &format!("chain driver '{driver_name}' stream error: {err}"),
                                        );
                                        tokio::select! {
                                            _ = tokio::time::sleep(Duration::from_millis(cfg.backoff_initial_ms.max(100))) => {}
                                            _ = stop_rx.changed() => break false,
                                        }
                                    }
                                }
                            }
                        }
                    };

                    // One snapshot serves the final save and the resume from memory.
                    let state = stream.state_file();
                    if ended {
                        state.apply_to_streams(&mut rs_cfg.streams);
                    }
                    if let Some(sv) = &mut saver {
                        sv.save_final(state).await;
                    }
                    if !ended {
                        return;
                    }

                    let delay = backoff.next_delay();
                    log_structured(
                        "WARN",
                        "seedcrust",
                        &format!(
                            "chain driver '{driver_name}' received END from upstream; reconnecting in {} ms",
                            delay.as_millis()
                        ),
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = stop_rx.changed() => return,
                    }
                }
            });

            self.stop_tx = Some(stop_tx);
            self.task = Some(task);
            Ok(())
        })
    }

    fn is_running(&self) -> bool {
        self.task.as_ref().is_some_and(|t| !t.is_finished())
    }

    fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>> {
        Box::pin(async move {
            if let Some(tx) = self.stop_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(task) = self.task.take() {
                let _ = task.await;
            }
            Ok(())
        })
    }
}

/// Writes the State File on the blocking pool, one write at a time.
struct StateSaver {
    path: PathBuf,
    format: StateFileFormat,
    running: Option<JoinHandle<()>>,
}

impl StateSaver {
    fn new(path: PathBuf, format: StateFileFormat) -> Self {
        Self {
            path,
            format,
            running: None,
        }
    }

    fn is_busy(&self) -> bool {
        self.running.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Start a write; the caller checked `is_busy`. Errors stay ignored until #164.
    fn spawn(&mut self, state: StateFile) {
        let (path, format) = (self.path.clone(), self.format);
        self.running = Some(tokio::task::spawn_blocking(move || {
            let _ = state.write_atomic(path, format);
        }));
    }

    /// Wait for the running write, then write `state` last so no older save can overwrite it.
    async fn save_final(&mut self, state: StateFile) {
        if let Some(running) = self.running.take() {
            let _ = running.await;
        }
        self.spawn(state);
        if let Some(running) = self.running.take() {
            let _ = running.await;
        }
    }
}

fn build_recordstream_config(cfg: &ChainDriverConfig) -> Result<RecordStreamConfig, DriverError> {
    let endpoint_raw = parse_stream_uri(cfg.endpoint.trim())
        .map_err(|e| DriverError::InvalidConfig(format!("invalid chain endpoint: {e}")))?;

    let mut sl_ep = match endpoint_raw {
        StreamEndpoint::SeedLink(ep) => ep,
        other => {
            return Err(DriverError::InvalidConfig(format!(
                "chain driver requires slink:// or slinks:// endpoint, got {other:?}"
            )));
        }
    };

    sl_ep.protocol = match cfg.protocol.to_ascii_lowercase().as_str() {
        "v3" | "3" | "3.1" => ProtocolPreference::PinV3,
        "v4" | "4" | "4.0" => ProtocolPreference::PinV4,
        _ => ProtocolPreference::Auto,
    };

    if !cfg.auth_jwt.trim().is_empty() {
        sl_ep.auth = Some(AuthCredentials::Jwt(cfg.auth_jwt.trim().to_string()));
    } else if !cfg.auth_user.trim().is_empty() {
        sl_ep.auth = Some(AuthCredentials::UserPass {
            username: cfg.auth_user.trim().to_string(),
            password: cfg.auth_password.clone(),
        });
    }

    let mut tls_opts = TlsClientOptions::default();
    if !cfg.ca_cert_file.trim().is_empty() {
        tls_opts.ca_cert_file = Some(PathBuf::from(cfg.ca_cert_file.trim()));
        tls_opts.use_native_roots = false;
    }
    if !cfg.ca_cert_dir.trim().is_empty() {
        tls_opts.ca_cert_dir = Some(PathBuf::from(cfg.ca_cert_dir.trim()));
        tls_opts.use_native_roots = false;
    }
    sl_ep.tls_options = tls_opts;

    let streams: Vec<StreamConfig> = if cfg.stations.is_empty() {
        vec![StreamConfig {
            station_id: "*".to_string(),
            selectors: Vec::new(),
            last_seq: None,
            last_timestamp: None,
        }]
    } else {
        cfg.stations
            .iter()
            .map(|spec| parse_station_spec(spec))
            .collect()
    };

    let mut rs_cfg = RecordStreamConfig::new(StreamEndpoint::SeedLink(sl_ep), streams);
    rs_cfg.io_timeout = Duration::from_secs(cfg.io_timeout_secs.max(1));
    rs_cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(cfg.backoff_initial_ms.max(50)),
        max: Duration::from_millis(cfg.backoff_max_ms.max(cfg.backoff_initial_ms.max(50))),
        ..BackoffPolicy::default()
    };
    Ok(rs_cfg)
}

fn parse_station_spec(spec: &str) -> StreamConfig {
    let trimmed = spec.trim();
    match trimmed.split_once(':') {
        Some((sta, sels)) => StreamConfig {
            station_id: sta.trim().to_string(),
            selectors: sels
                .split_ascii_whitespace()
                .map(ToString::to_string)
                .collect(),
            last_seq: None,
            last_timestamp: None,
        },
        None => StreamConfig {
            station_id: trimmed.to_string(),
            selectors: Vec::new(),
            last_seq: None,
            last_timestamp: None,
        },
    }
}
