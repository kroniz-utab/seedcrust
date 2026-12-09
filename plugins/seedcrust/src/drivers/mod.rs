pub mod chain;
pub mod legacy_pipe;
pub mod mseedfifo;
pub mod mseedscan;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crust_plugin_sdk::log_structured;
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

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
    ingest_task: Option<JoinHandle<()>>,
    shutdown_tx: watch::Sender<bool>,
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
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let ingest_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    maybe_pkt = rx.recv() => {
                        match maybe_pkt {
                            Some(pkt) => {
                                if let Err(err) = pipeline.ingest_record(&pkt.raw_mseed) {
                                    log_structured(
                                        "WARN",
                                        "seedcrust",
                                        &format!("driver '{}' packet rejected: {err}", pkt.driver_name),
                                    );
                                }
                            }
                            None => break,
                        }
                    }
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            while let Ok(pkt) = rx.try_recv() {
                                let _ = pipeline.ingest_record(&pkt.raw_mseed);
                            }
                            break;
                        }
                    }
                }
            }
        });

        let mut mgr = Self {
            tx,
            drivers: Vec::new(),
            ingest_task: Some(ingest_task),
            shutdown_tx,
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
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.ingest_task.take() {
            let _ = handle.await;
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

    #[tokio::test]
    async fn reload_with_unchanged_config_still_replaces_a_finished_driver() {
        let config = SeedcrustConfig::default();
        let stopped = Arc::new(AtomicBool::new(false));
        let (tx, _rx) = mpsc::channel(1);
        let mut mgr = DriverManager {
            tx,
            drivers: vec![Box::new(DeadDriver(Arc::clone(&stopped)))],
            ingest_task: None,
            shutdown_tx: watch::channel(false).0,
            applied: Some(config.drivers.clone()),
        };
        mgr.reload(&config).await.unwrap();
        assert!(stopped.load(Ordering::SeqCst), "dead driver was kept");
    }
}
