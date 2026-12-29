use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use crust_plugin_sdk::log_structured;
use crust_recordstream::{
    BackoffPolicy, BackoffState, ConnectionStatus, ProtocolPreference, RecordStream,
    RecordStreamConfig, StateFile, StateFileFormat, StreamEndpoint, TlsClientOptions,
    parse_stream_uri,
};
use crust_slink_proto::{AuthCredentials, StreamConfig};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::ChainDriverConfig;
use crate::drivers::health::DriverHealth;
use crate::drivers::{Driver, DriverError, DriverFuture, IngestedPacket};

/// Repeats of one failure are logged at most this often.
const REPEAT_WARN: Duration = Duration::from_secs(600);

/// Native `chain` Driver cascading from an upstream SeedLink v3.1/v4.0 server via
/// `crust-recordstream`, with State File recovery, TLS/auth, and exponential backoff.
pub struct ChainDriver {
    cfg: ChainDriverConfig,
    stop_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
    health: SharedHealth,
}

/// Lets a failure log once, then again only after `interval`, until [`Self::reset`].
struct WarnGate {
    last: Option<Instant>,
    interval: Duration,
}

impl WarnGate {
    fn new(interval: Duration) -> Self {
        Self {
            last: None,
            interval,
        }
    }

    /// `true` when the failure should be logged now.
    fn due(&mut self) -> bool {
        let due = self.last.is_none_or(|t| t.elapsed() >= self.interval);
        if due {
            self.last = Some(Instant::now());
        }
        due
    }

    /// Ends the episode; `true` if it had been logged.
    fn reset(&mut self) -> bool {
        self.last.take().is_some()
    }
}

#[derive(Default)]
struct HealthState {
    status: Option<ConnectionStatus>,
    /// Reconnects of streams that ended, plus one per stream created after `END`.
    past_reconnects: u64,
    /// Last error `connect()` or `next_record()` returned, or that an ended stream had seen.
    last_error: Option<(SystemTime, String)>,
}

impl HealthState {
    /// The newer of the returned errors and those the live stream retried by itself.
    fn latest_error(&self) -> Option<(SystemTime, String)> {
        let retried = self.status.as_ref().and_then(ConnectionStatus::last_error);
        let retried = retried.map(|e| (e.at, e.message));
        self.last_error.clone().max(retried)
    }
}

/// Health state shared between the Driver and its task.
#[derive(Clone, Default)]
struct SharedHealth(Arc<StdMutex<HealthState>>);

impl SharedHealth {
    fn with(&self, f: impl FnOnce(&mut HealthState)) {
        if let Ok(mut state) = self.0.lock() {
            f(&mut state);
        }
    }

    fn snapshot(&self) -> DriverHealth {
        let Ok(state) = self.0.lock() else {
            return DriverHealth::default();
        };
        let live = state
            .status
            .as_ref()
            .map_or(0, ConnectionStatus::reconnects);
        DriverHealth {
            reconnects: state.past_reconnects + live,
            last_error: state.latest_error().map(|(_, message)| message),
        }
    }
}

/// The configured password or token, which an upstream error may echo.
fn configured_secret(cfg: &ChainDriverConfig) -> String {
    match cfg.auth_jwt.trim() {
        "" if !cfg.auth_user.trim().is_empty() => cfg.auth_password.clone(),
        jwt => jwt.to_string(),
    }
}

fn redact(msg: String, secret: &str) -> String {
    if secret.is_empty() {
        msg
    } else {
        msg.replace(secret, "***")
    }
}

impl ChainDriver {
    pub fn new(cfg: ChainDriverConfig) -> Self {
        Self {
            cfg,
            stop_tx: None,
            task: None,
            health: SharedHealth::default(),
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
            let health = self.health.clone();
            let secret = configured_secret(&cfg);

            let mut rs_cfg = build_recordstream_config(&cfg)?;
            if cfg.state_file.trim().is_empty() {
                warn(&format!(
                    "chain driver '{driver_name}' has no state_file: the resume position is lost on a restart"
                ));
            }
            let state_path =
                (!cfg.state_file.trim().is_empty()).then(|| PathBuf::from(cfg.state_file.trim()));
            let state_fmt = if cfg.state_format.eq_ignore_ascii_case("legacy") {
                StateFileFormat::Legacy
            } else {
                StateFileFormat::V2
            };

            let task = tokio::spawn(async move {
                if let Some(sp) = &state_path {
                    restore_state(&driver_name, sp, &mut rs_cfg.streams);
                }

                let mut backoff = BackoffState::new(rs_cfg.backoff);
                let mut saver =
                    state_path.map(|path| StateSaver::new(&driver_name, path, state_fmt));
                let mut last_save = Instant::now();
                let mut connect_gate = WarnGate::new(REPEAT_WARN);
                let mut stream_gate = WarnGate::new(REPEAT_WARN);
                let mut end_gate = WarnGate::new(REPEAT_WARN);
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
                            Some(Ok(rs)) => {
                                health.with(|h| h.status = Some(rs.connection_status()));
                                break rs;
                            }
                            Some(Err(err)) => {
                                let delay = backoff.next_delay();
                                let err = redact(err.to_string(), &secret);
                                if connect_gate.due() {
                                    log_structured(
                                        "WARN",
                                        "seedcrust",
                                        &format!(
                                            "chain driver '{driver_name}' connect error: {err}; retrying in {} ms",
                                            delay.as_millis()
                                        ),
                                    );
                                }
                                health.with(|h| h.last_error = Some((SystemTime::now(), err)));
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
                                        if connect_gate.reset() | stream_gate.reset() {
                                            log_structured(
                                                "INFO",
                                                "seedcrust",
                                                &format!("chain driver '{driver_name}' recovered"),
                                            );
                                        }
                                        end_gate.reset();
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
                                        let err = redact(err.to_string(), &secret);
                                        if stream_gate.due() {
                                            log_structured(
                                                "WARN",
                                                "seedcrust",
                                                &format!("chain driver '{driver_name}' stream error: {err}"),
                                            );
                                        }
                                        health.with(|h| h.last_error = Some((SystemTime::now(), err)));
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
                        health.with(|h| {
                            h.last_error = h.latest_error();
                            let ended = h.status.take().map_or(0, |s| s.reconnects());
                            h.past_reconnects += ended + 1;
                        });
                    }
                    if let Some(sv) = &mut saver {
                        sv.save_final(state).await;
                    }
                    if !ended {
                        return;
                    }

                    let delay = backoff.next_delay();
                    if end_gate.due() {
                        log_structured(
                            "WARN",
                            "seedcrust",
                            &format!(
                                "chain driver '{driver_name}' received END from upstream; reconnecting in {} ms",
                                delay.as_millis()
                            ),
                        );
                    }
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

    fn quiet_warn_secs(&self) -> u64 {
        self.cfg.quiet_warn_secs
    }

    fn health(&self) -> DriverHealth {
        self.health.snapshot()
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

fn warn(msg: &str) {
    log_structured("WARN", "seedcrust", msg);
}

/// Resume from the State File; a missing file is normal, anything else is worth a warning.
fn restore_state(driver: &str, path: &Path, streams: &mut Vec<StreamConfig>) {
    match StateFile::load(path) {
        Ok(Some((state, warnings))) => {
            if let Some(first) = warnings.first() {
                warn(&format!(
                    "chain driver '{driver}' state file {} has {} malformed line(s), first at line {}: {}",
                    path.display(),
                    warnings.len(),
                    first.line_number,
                    first.message
                ));
            }
            state.apply_to_streams(streams);
        }
        Ok(None) => {}
        Err(err) => warn(&format!(
            "chain driver '{driver}' cannot load state file {}: {err}; starting without a resume position",
            path.display()
        )),
    }
}

/// Writes the State File on the blocking pool, one write at a time.
struct StateSaver {
    driver: String,
    path: PathBuf,
    format: StateFileFormat,
    running: Option<JoinHandle<()>>,
    /// Shared with the blocking writes, which log their own result.
    gate: Arc<StdMutex<WarnGate>>,
}

impl StateSaver {
    fn new(driver: &str, path: PathBuf, format: StateFileFormat) -> Self {
        Self {
            driver: driver.to_string(),
            path,
            format,
            running: None,
            gate: Arc::new(StdMutex::new(WarnGate::new(REPEAT_WARN))),
        }
    }

    fn is_busy(&self) -> bool {
        self.running.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Start a write; the caller checked `is_busy`.
    fn spawn(&mut self, state: StateFile) {
        let (path, format) = (self.path.clone(), self.format);
        let (driver, gate) = (self.driver.clone(), Arc::clone(&self.gate));
        self.running = Some(tokio::task::spawn_blocking(move || {
            let result = state.write_atomic(&path, format);
            let Ok(mut gate) = gate.lock() else { return };
            match result {
                Err(err) if gate.due() => warn(&format!(
                    "chain driver '{driver}' cannot save state file {}: {err}",
                    path.display()
                )),
                Ok(()) if gate.reset() => log_structured(
                    "INFO",
                    "seedcrust",
                    &format!(
                        "chain driver '{driver}' saved state file {} again",
                        path.display()
                    ),
                ),
                _ => {}
            }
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

/// Checks the entry the way `start` would, without starting or touching anything.
pub(super) fn validate(cfg: &ChainDriverConfig) -> Result<(), DriverError> {
    build_recordstream_config(cfg).map(|_| ())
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
    // The client probes only if the interval is not above `io_timeout`.
    rs_cfg.keepalive_interval = (cfg.keepalive_secs > 0)
        .then(|| Duration::from_secs(cfg.keepalive_secs).min(rs_cfg.io_timeout));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_hides_the_secret_and_keeps_the_rest() {
        assert_eq!(
            redact("bad token s3cret!".into(), "s3cret"),
            "bad token ***!"
        );
        assert_eq!(redact("plain".into(), ""), "plain");
    }

    #[test]
    fn keepalive_is_off_by_default_and_capped_at_the_io_timeout() {
        let mut cfg = ChainDriverConfig {
            endpoint: "slink://127.0.0.1:18000".into(),
            io_timeout_secs: 10,
            ..Default::default()
        };
        let keepalive =
            |cfg: &ChainDriverConfig| build_recordstream_config(cfg).unwrap().keepalive_interval;
        assert_eq!(keepalive(&cfg), None);
        cfg.keepalive_secs = 4;
        assert_eq!(keepalive(&cfg), Some(Duration::from_secs(4)));
        cfg.keepalive_secs = 60;
        assert_eq!(keepalive(&cfg), Some(Duration::from_secs(10)));
    }

    #[test]
    fn the_secret_is_the_jwt_else_the_password_of_a_user() {
        let mut cfg = ChainDriverConfig::default();
        assert_eq!(configured_secret(&cfg), "");
        cfg.auth_password = "pw".into();
        assert_eq!(
            configured_secret(&cfg),
            "",
            "no user: the password is unused"
        );
        cfg.auth_user = "u".into();
        assert_eq!(configured_secret(&cfg), "pw");
        cfg.auth_jwt = " tok ".into();
        assert_eq!(configured_secret(&cfg), "tok");
    }

    #[test]
    fn a_gate_lets_one_failure_through_until_the_episode_ends() {
        let mut gate = WarnGate::new(Duration::from_secs(3600));
        assert!(gate.due());
        assert!(!gate.due());
        assert!(gate.reset());
        assert!(!gate.reset());
        assert!(gate.due());
        let mut fast = WarnGate::new(Duration::ZERO);
        assert!(fast.due() && fast.due());
    }
}
