use std::path::PathBuf;
use std::time::{Duration, Instant};

use crust_plugin_sdk::log_structured;
use crust_recordstream::{
    BackoffPolicy, ProtocolPreference, RecordStream, RecordStreamConfig, StateFile,
    StateFileFormat, StreamEndpoint, TlsClientOptions, parse_stream_uri,
};
use crust_slink_proto::{AuthCredentials, StreamConfig};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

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
                    apply_state_to_streams(&mut rs_cfg.streams, &sf);
                }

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
                            log_structured(
                                "WARN",
                                "seedcrust",
                                &format!("chain driver '{driver_name}' connect error: {err}"),
                            );
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_millis(cfg.backoff_initial_ms.max(100))) => {}
                                _ = stop_rx.changed() => return,
                            }
                        }
                        None => return,
                    }
                };

                let mut last_save = Instant::now();
                let save_interval = Duration::from_secs(30);

                loop {
                    tokio::select! {
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        rec_res = stream.next_record() => {
                            match rec_res {
                                Ok(Some(rec)) => {
                                    let pkt = IngestedPacket {
                                        raw_mseed: rec.envelope.record,
                                        driver_name: driver_name.clone(),
                                    };
                                    if tx.send(pkt).await.is_err() {
                                        break;
                                    }
                                    if let Some(sp) = &state_path
                                        && last_save.elapsed() >= save_interval
                                    {
                                        let _ = stream.save_state(sp, state_fmt);
                                        last_save = Instant::now();
                                    }
                                }
                                Ok(None) => break,
                                Err(err) => {
                                    log_structured(
                                        "WARN",
                                        "seedcrust",
                                        &format!("chain driver '{driver_name}' stream error: {err}"),
                                    );
                                    tokio::select! {
                                        _ = tokio::time::sleep(Duration::from_millis(cfg.backoff_initial_ms.max(100))) => {}
                                        _ = stop_rx.changed() => break,
                                    }
                                }
                            }
                        }
                    }
                }

                if let Some(sp) = &state_path {
                    let _ = stream.save_state(sp, state_fmt);
                }
            });

            self.stop_tx = Some(stop_tx);
            self.task = Some(task);
            Ok(())
        })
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

fn apply_state_to_streams(streams: &mut Vec<StreamConfig>, state: &StateFile) {
    for entry in &state.entries {
        if let Some(st) = streams
            .iter_mut()
            .find(|s| s.station_id == entry.station_id)
        {
            st.last_seq = entry.sequence;
            st.last_timestamp = entry.timestamp.clone();
        } else if let Some(wild) = streams
            .iter()
            .find(|s| {
                s.is_wildcard() && crust_slink_proto::glob_match(&entry.station_id, &s.station_id)
            })
            .cloned()
        {
            streams.push(StreamConfig {
                station_id: entry.station_id.clone(),
                selectors: wild.selectors,
                last_seq: entry.sequence,
                last_timestamp: entry.timestamp.clone(),
            });
        }
    }
}
