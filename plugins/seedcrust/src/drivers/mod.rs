pub mod chain;
pub mod health;
pub mod legacy_pipe;
pub mod mseedfifo;
pub mod mseedscan;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Instant, SystemTime};

use crust_plugin_sdk::log_structured;
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::config::{ChainDriverConfig, DriversConfig, MseedFifoDriverConfig, SeedcrustConfig};
use crate::shm::IngestPipeline;
use health::{DriverHealth, DriverStatus, ProblemKind};

pub type DriverFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone)]
pub struct IngestedPacket {
    pub raw_mseed: Vec<u8>,
    pub driver_name: String,
}

#[derive(Debug, Error)]
pub enum DriverError {
    #[error("invalid driver configuration: {0}")]
    InvalidConfig(String),
    #[error("driver I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("driver runtime error: {0}")]
    Runtime(String),
}

/// Internal acquisition `Driver` lifecycle contract (`start` / `stop`).
pub trait Driver: Send + Sync {
    fn name(&self) -> &str;
    fn start(
        &mut self,
        tx: mpsc::Sender<IngestedPacket>,
    ) -> DriverFuture<'_, Result<(), DriverError>>;
    fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>>;
    /// `false` once the driver's task has ended on its own (crashed or gave up).
    fn is_running(&self) -> bool {
        true
    }
    /// Seconds without a record before the Driver counts as quiet (`0` = never).
    fn quiet_warn_secs(&self) -> u64 {
        0
    }
    /// Reconnect count and last error; a Driver that does not track them reports none.
    fn health(&self) -> DriverHealth {
        DriverHealth::default()
    }
}

/// When a record arrived: monotonic for the quiet check, wall clock to show.
type RecordTime = (Instant, SystemTime);

/// Health bookkeeping of one running Driver.
struct Watch {
    started: Instant,
    problem: Option<ProblemKind>,
}

/// `name` if still free, else `name#2`, `name#3`, ... so that every Driver has its own record time.
fn unique_name(used: &mut HashSet<String>, name: &str) -> String {
    let mut candidate = name.to_string();
    let mut n = 1;
    while !used.insert(candidate.clone()) {
        n += 1;
        candidate = format!("{name}#{n}");
    }
    candidate
}

/// Prefixes a config error with the Driver it belongs to.
fn named(kind: &str, name: &str, err: DriverError) -> DriverError {
    match err {
        DriverError::InvalidConfig(msg) => {
            DriverError::InvalidConfig(format!("{kind} driver '{name}': {msg}"))
        }
        other => other,
    }
}

fn is_chain_enabled(cfg: &ChainDriverConfig) -> bool {
    cfg.enabled && !cfg.endpoint.trim().is_empty()
}

fn is_fifo_enabled(cfg: &MseedFifoDriverConfig) -> bool {
    cfg.enabled && !cfg.fifo_path.trim().is_empty()
}

/// Not yet started Drivers for every enabled entry, in start order, with unique names.
fn configured_drivers(drivers: &DriversConfig) -> Vec<Box<dyn Driver>> {
    fn add<C: Clone, D: Driver + 'static>(
        out: &mut Vec<Box<dyn Driver>>,
        used: &mut HashSet<String>,
        cfgs: &[C],
        on: impl Fn(&C) -> bool,
        name: impl Fn(&mut C) -> &mut String,
        make: impl Fn(C) -> D,
    ) {
        for cfg in cfgs.iter().filter(|c| on(c)) {
            let mut cfg = cfg.clone();
            let unique = unique_name(used, name(&mut cfg));
            *name(&mut cfg) = unique;
            out.push(Box::new(make(cfg)));
        }
    }
    let (mut out, mut used) = (Vec::new(), HashSet::new());
    add(
        &mut out,
        &mut used,
        &drivers.chain,
        is_chain_enabled,
        |c| &mut c.name,
        chain::ChainDriver::new,
    );
    add(
        &mut out,
        &mut used,
        &drivers.mseedscan,
        |c| c.enabled && !c.dirs.is_empty(),
        |c| &mut c.name,
        mseedscan::MseedScanDriver::new,
    );
    add(
        &mut out,
        &mut used,
        &drivers.mseedfifo,
        is_fifo_enabled,
        |c| &mut c.name,
        mseedfifo::MseedFifoDriver::new,
    );
    add(
        &mut out,
        &mut used,
        &drivers.legacy_pipe,
        |c| c.enabled && !c.command.trim().is_empty(),
        |c| &mut c.name,
        legacy_pipe::LegacyPipeDriver::new,
    );
    out
}

/// Two chain entries on one State File overwrite each other's resume position.
fn warn_shared_state_files(chains: &[ChainDriverConfig]) {
    let mut seen = HashSet::new();
    let mut warned = HashSet::new();
    for cfg in chains.iter().filter(|c| is_chain_enabled(c)) {
        let path = cfg.state_file.trim();
        if !path.is_empty() && !seen.insert(path) && warned.insert(path) {
            log_structured(
                "WARN",
                "seedcrust",
                &format!(
                    "several chain drivers share the state file {path}: they overwrite each other's resume position"
                ),
            );
        }
    }
}

/// Orchestrates all enabled acquisition Drivers feeding a bounded channel into [`IngestPipeline`].
pub struct DriverManager {
    tx: mpsc::Sender<IngestedPacket>,
    drivers: Vec<Box<dyn Driver>>,
    ingest_thread: Option<std::thread::JoinHandle<()>>,
    /// Dropped (by [`Self::stop`], or with the manager) to end the ingest thread.
    stop_tx: Option<oneshot::Sender<()>>,
    /// Driver config the running `drivers` were started from (`None` after a failed respawn).
    applied: Option<DriversConfig>,
    /// Time of the last record per Driver name, written by the ingest thread.
    last_records: Arc<StdMutex<HashMap<String, RecordTime>>>,
    watches: HashMap<String, Watch>,
}

impl DriverManager {
    pub async fn start_from_config(
        config: &SeedcrustConfig,
        pipeline: IngestPipeline,
    ) -> Result<Self, DriverError> {
        let cap = config.drivers.channel_capacity.max(64);
        let (tx, mut rx) = mpsc::channel::<IngestedPacket>(cap);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        // Its own thread: an append can stall on the disk under the ring lock, which would freeze
        // a Tokio worker. Not the blocking pool either: dropping the runtime waits for that.
        let runtime = tokio::runtime::Handle::current();
        let last_records: Arc<StdMutex<HashMap<String, RecordTime>>> = Arc::default();
        let noted = Arc::clone(&last_records);
        let consume = async move {
            let ingest = |pkt: IngestedPacket| {
                if let Ok(mut times) = noted.lock() {
                    times.insert(pkt.driver_name.clone(), (Instant::now(), SystemTime::now()));
                }
                if let Err(err) = pipeline.ingest_record(&pkt.raw_mseed) {
                    log_structured(
                        "WARN",
                        "seedcrust",
                        &format!("driver '{}' packet rejected: {err}", pkt.driver_name),
                    );
                }
            };
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    pkt = rx.recv() => match pkt {
                        Some(pkt) => ingest(pkt),
                        None => break,
                    },
                }
            }
            // Closing first ends the drain even while a sender is alive; queued packets still go in.
            rx.close();
            while let Some(pkt) = rx.recv().await {
                ingest(pkt);
            }
        };
        let ingest_thread = std::thread::Builder::new()
            .name("seedcrust-ingest".to_string())
            .spawn(move || runtime.block_on(consume))?;

        let mut mgr = Self {
            tx,
            drivers: Vec::new(),
            ingest_thread: Some(ingest_thread),
            stop_tx: Some(stop_tx),
            applied: None,
            last_records,
            watches: HashMap::new(),
        };
        mgr.spawn_configured_drivers(config, false).await?;
        mgr.applied = Some(config.drivers.clone());
        Ok(mgr)
    }

    /// Checks every enabled entry without starting or creating anything, so that an invalid
    /// config can be refused before the running Drivers are touched.
    pub fn validate(config: &SeedcrustConfig) -> Result<(), DriverError> {
        let drivers = &config.drivers;
        for cfg in drivers.chain.iter().filter(|c| is_chain_enabled(c)) {
            chain::validate(cfg).map_err(|e| named("chain", &cfg.name, e))?;
        }
        for cfg in drivers.mseedfifo.iter().filter(|c| is_fifo_enabled(c)) {
            mseedfifo::validate(cfg).map_err(|e| named("mseedfifo", &cfg.name, e))?;
        }
        Ok(())
    }

    /// Starts every enabled Driver. With `keep_going` (a reload) a Driver that fails to start stays
    /// in the list, reported as not running, and the later ones still start; the first error is
    /// returned at the end. Without it (startup) the first error ends the loop.
    async fn spawn_configured_drivers(
        &mut self,
        config: &SeedcrustConfig,
        keep_going: bool,
    ) -> Result<(), DriverError> {
        warn_shared_state_files(&config.drivers.chain);
        let mut first_err = None;
        for mut drv in configured_drivers(&config.drivers) {
            let started = drv.start(self.tx.clone()).await;
            if let Err(err) = started {
                if !keep_going {
                    return Err(err);
                }
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!("driver '{}' failed to start: {err}", drv.name()),
                );
                first_err.get_or_insert(err);
            }
            self.drivers.push(drv);
        }
        first_err.map_or(Ok(()), Err)
    }

    /// One health tick: log problem episodes and return the status of every Driver.
    pub fn check(&mut self, now: Instant) -> Vec<DriverStatus> {
        let records = self
            .last_records
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let mut statuses = Vec::new();
        for drv in &self.drivers {
            let name = drv.name().to_string();
            let watch = self.watches.entry(name.clone()).or_insert(Watch {
                started: now,
                problem: None,
            });
            let last_record = records.get(&name).copied();
            let since = last_record.map_or(watch.started, |(at, _)| at);
            let quiet_for = now.saturating_duration_since(since);
            let running = drv.is_running();
            let kind = health::assess(running, quiet_for, drv.quiet_warn_secs());
            if let Some((level, msg)) = health::transition(&name, watch.problem, kind, quiet_for) {
                log_structured(level, "seedcrust", &msg);
            }
            watch.problem = kind;
            let DriverHealth {
                reconnects,
                last_error,
            } = drv.health();
            statuses.push(DriverStatus {
                name,
                running,
                last_record: last_record.map(|(_, wall)| wall),
                reconnects,
                last_error,
                problem: kind.map(|k| health::problem_text(k, quiet_for)),
            });
        }
        statuses
    }

    pub async fn reload(&mut self, config: &SeedcrustConfig) -> Result<(), DriverError> {
        // Restarting drops in-flight data and resets driver state; skip it when nothing changed
        // (e.g. only `[auth]` was edited). `channel_capacity` also counts: it needs a new manager
        // to take effect anyway, so equality on the whole struct is the simple, safe test.
        // A driver whose task has ended is restarted regardless; edited files the config only
        // points at (e.g. `ca_cert_file`) need a real restart.
        if self.applied.as_ref() == Some(&config.drivers)
            && self.drivers.iter().all(|d| d.is_running())
        {
            return Ok(());
        }
        Self::validate(config)?;
        self.applied = None;
        self.stop_drivers().await;
        self.spawn_configured_drivers(config, true).await?;
        self.applied = Some(config.drivers.clone());
        Ok(())
    }

    pub async fn stop(&mut self) {
        self.stop_drivers().await;
        self.stop_tx = None;
        if let Some(thread) = self.ingest_thread.take() {
            let _ = tokio::task::spawn_blocking(move || thread.join()).await;
        }
    }

    async fn stop_drivers(&mut self) {
        for drv in &mut self.drivers {
            if let Err(err) = drv.stop().await {
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!("error stopping driver '{}': {err}", drv.name()),
                );
            }
        }
        self.drivers.clear();
        self.watches.clear();
        if let Ok(mut times) = self.last_records.lock() {
            times.clear();
        }
    }
}

pub type SharedDriverManager = Arc<Mutex<DriverManager>>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DeadDriver(Arc<AtomicBool>);

    impl Driver for DeadDriver {
        fn name(&self) -> &str {
            "dead"
        }
        fn start(
            &mut self,
            _: mpsc::Sender<IngestedPacket>,
        ) -> DriverFuture<'_, Result<(), DriverError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>> {
            self.0.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn is_running(&self) -> bool {
            false
        }
    }

    async fn manager() -> (tempfile::TempDir, IngestPipeline, DriverManager) {
        let dir = tempfile::TempDir::new().unwrap();
        let config = SeedcrustConfig::default();
        let ring = config.ringbuffer.open(&dir.path().join("ring")).unwrap();
        let pipeline = IngestPipeline::new(Arc::new(std::sync::RwLock::new(ring)), None);
        let manager = DriverManager::start_from_config(&config, pipeline.clone())
            .await
            .unwrap();
        (dir, pipeline, manager)
    }

    fn packet() -> IngestedPacket {
        use crust_mseed::{NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
        let sid = SourceId::from_nslc("XX", "AAA", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, 0, 0).unwrap();
        let options = PackOptions::new(sid, t, 100.0);
        let mut records = pack_v2(&options, SampleSlice::I32(&[1, 2, 3])).unwrap().0;
        IngestedPacket {
            raw_mseed: records.pop().unwrap(),
            driver_name: "test".to_string(),
        }
    }

    #[tokio::test]
    async fn stop_drains_queued_packets_while_a_sender_is_still_alive() {
        let (_dir, pipeline, mut mgr) = manager().await;
        let tx = mgr.tx.clone();
        // Held until the packets are queued, so stop() finds them still in the channel.
        let ring = Arc::clone(pipeline.ring());
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (queued_tx, queued_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _guard = ring.write().unwrap();
            locked_tx.send(()).unwrap();
            queued_rx.recv().unwrap();
        });
        locked_rx.recv().unwrap();
        for _ in 0..10 {
            tx.send(packet()).await.unwrap();
        }

        // stop() is polled first, so it is under way before the consumer can empty the channel.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(biased; mgr.stop(), async { queued_tx.send(()).unwrap() })
        })
        .await
        .expect("stop hung");
        holder.join().unwrap();
        assert_eq!(pipeline.ring().read().unwrap().len(), 10);
        assert!(tx.send(packet()).await.is_err(), "consumer still running");
    }

    #[tokio::test]
    async fn dropping_the_manager_ends_the_consumer_while_a_sender_is_still_alive() {
        let (_dir, _pipeline, mgr) = manager().await;
        let tx = mgr.tx.clone();
        drop(mgr);
        tokio::time::timeout(std::time::Duration::from_secs(5), tx.closed())
            .await
            .expect("consumer still running");
    }

    #[tokio::test]
    async fn reload_with_unchanged_config_still_replaces_a_finished_driver() {
        let config = SeedcrustConfig::default();
        let stopped = Arc::new(AtomicBool::new(false));
        let (tx, _rx) = mpsc::channel(1);
        let mut mgr = DriverManager {
            tx,
            drivers: vec![Box::new(DeadDriver(Arc::clone(&stopped)))],
            ingest_thread: None,
            stop_tx: None,
            applied: Some(config.drivers.clone()),
            last_records: Arc::default(),
            watches: HashMap::new(),
        };
        mgr.reload(&config).await.unwrap();
        assert!(stopped.load(Ordering::SeqCst), "dead driver was kept");
    }

    /// Running, but never reports a record unless the test sends one as "test".
    struct QuietDriver;

    impl Driver for QuietDriver {
        fn name(&self) -> &str {
            "test"
        }
        fn start(
            &mut self,
            _: mpsc::Sender<IngestedPacket>,
        ) -> DriverFuture<'_, Result<(), DriverError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&mut self) -> DriverFuture<'_, Result<(), DriverError>> {
            Box::pin(async { Ok(()) })
        }
        fn quiet_warn_secs(&self) -> u64 {
            1
        }
    }

    #[tokio::test]
    async fn a_finished_driver_is_reported_not_running_without_a_reload() {
        let (tx, _rx) = mpsc::channel(1);
        let mut mgr = DriverManager {
            tx,
            drivers: vec![Box::new(DeadDriver(Arc::default()))],
            ingest_thread: None,
            stop_tx: None,
            applied: None,
            last_records: Arc::default(),
            watches: HashMap::new(),
        };
        let statuses = mgr.check(Instant::now());
        assert!(!statuses[0].running);
        assert_eq!(statuses[0].problem.as_deref(), Some("not running"));
        let text = health::degraded_text(&statuses).unwrap();
        assert!(
            text.contains("dead") && text.contains("not running"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn a_quiet_driver_is_a_problem_until_a_record_arrives() {
        let (_dir, _pipeline, mut mgr) = manager().await;
        mgr.drivers.push(Box::new(QuietDriver));
        let t0 = Instant::now();
        assert_eq!(mgr.check(t0)[0].problem, None);
        let later = t0 + std::time::Duration::from_secs(2);
        let quiet = &mgr.check(later)[0];
        assert!(quiet.running && quiet.last_record.is_none());
        assert!(quiet.problem.as_deref().unwrap().contains("no record"));

        mgr.tx.send(packet()).await.unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while mgr.check(Instant::now())[0].last_record.is_none() {
            assert!(std::time::Instant::now() < deadline, "record never noted");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(mgr.check(Instant::now())[0].problem, None);
    }

    #[test]
    fn duplicate_driver_names_get_unique_suffixes() {
        let mut used = HashSet::new();
        let names: Vec<String> = ["chain", "chain", "chain", "other"]
            .iter()
            .map(|n| unique_name(&mut used, n))
            .collect();
        assert_eq!(names, ["chain", "chain#2", "chain#3", "other"]);
    }
}
