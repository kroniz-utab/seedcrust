pub mod chain;
pub mod legacy_pipe;
pub mod mseedfifo;
pub mod mseedscan;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crust_plugin_sdk::log_structured;
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::config::{DriversConfig, SeedcrustConfig};
use crate::shm::IngestPipeline;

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
        let consume = async move {
            let ingest = |pkt: IngestedPacket| {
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
        };
        mgr.spawn_configured_drivers(config).await?;
        mgr.applied = Some(config.drivers.clone());
        Ok(mgr)
    }

    async fn spawn_configured_drivers(
        &mut self,
        config: &SeedcrustConfig,
    ) -> Result<(), DriverError> {
        for cfg in &config.drivers.chain {
            if cfg.enabled && !cfg.endpoint.trim().is_empty() {
                let mut drv: Box<dyn Driver> = Box::new(chain::ChainDriver::new(cfg.clone()));
                drv.start(self.tx.clone()).await?;
                self.drivers.push(drv);
            }
        }
        for cfg in &config.drivers.mseedscan {
            if cfg.enabled && !cfg.dirs.is_empty() {
                let mut drv: Box<dyn Driver> =
                    Box::new(mseedscan::MseedScanDriver::new(cfg.clone()));
                drv.start(self.tx.clone()).await?;
                self.drivers.push(drv);
            }
        }
        for cfg in &config.drivers.mseedfifo {
            if cfg.enabled && !cfg.fifo_path.trim().is_empty() {
                let mut drv: Box<dyn Driver> =
                    Box::new(mseedfifo::MseedFifoDriver::new(cfg.clone()));
                drv.start(self.tx.clone()).await?;
                self.drivers.push(drv);
            }
        }
        for cfg in &config.drivers.legacy_pipe {
            if cfg.enabled && !cfg.command.trim().is_empty() {
                let mut drv: Box<dyn Driver> =
                    Box::new(legacy_pipe::LegacyPipeDriver::new(cfg.clone()));
                drv.start(self.tx.clone()).await?;
                self.drivers.push(drv);
            }
        }
        Ok(())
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
        self.applied = None;
        self.stop_drivers().await;
        self.spawn_configured_drivers(config).await?;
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
        };
        mgr.reload(&config).await.unwrap();
        assert!(stopped.load(Ordering::SeqCst), "dead driver was kept");
    }
}
