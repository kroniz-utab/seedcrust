#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! `seedcrust` CrustComP Plugin: persistent segmented Ringbuffer, `shm://` waveform egress,
//! dual-version SeedLink v3.1 / FDSN v4.0 TCP/TLS server, native Drivers, and `fd 63` Legacy Shim.

pub mod auth;
pub mod config;
pub mod drivers;
pub mod info;
pub mod ringbuffer;
pub mod scope;
pub mod server;
pub mod shm;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant};

use crust_config::CrustRoot;
use crust_plugin_sdk::{PluginContext, log_structured};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use crate::config::SeedcrustConfig;
use crate::drivers::DriverManager;
use crate::drivers::health::SharedStatuses;
use crate::ringbuffer::RingBuffer;
use crate::scope::ScopeState;
use crate::server::{
    SeedcrustRuntimeSnapshot, ServerState, build_tls_acceptor, current_utc_iso, run_listener,
};
use crate::shm::{IngestPipeline, ShmEgress};

/// Time from the start of a stop until the ringbuffer sync gives up, below the Supervisor's 15 s
/// stop grace (#126) with room for the exit.
const RING_SYNC_BUDGET: Duration = Duration::from_secs(8);

/// One flush tick. Blocking: it takes the ring lock, which an append can hold across a stalled
/// disk write.
fn flush_new_records(ring: &RwLock<RingBuffer>) {
    let writebacks = ring
        .write()
        .map(|mut guard| guard.take_writeback())
        .unwrap_or_default();
    if writebacks.is_empty() {
        return;
    }
    // Flushed outside the ring lock: it can block while the disk queue is full.
    // A sealed segment is synced here, once, so shutdown has little left.
    let mut synced = Vec::new();
    let mut res = Ok(());
    for w in writebacks {
        match w.flush() {
            Ok(first_seq) => synced.extend(first_seq),
            Err(err) => res = Err(err),
        }
    }
    if let Err(err) = res {
        log_structured(
            "WARN",
            "seedcrust",
            &format!("ringbuffer flush error: {err}"),
        );
    }
    if let Ok(mut guard) = ring.write() {
        guard.mark_synced(&synced);
    }
}

/// Publishes the Driver health every second. `try_lock`: a reload holding the manager must not
/// hold this up, nor shutdown; the last statuses stay until the next tick gets the lock.
async fn run_health_checks(
    manager: Arc<Mutex<DriverManager>>,
    statuses: SharedStatuses,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                let checked = manager.try_lock().map(|mut m| m.check(Instant::now()));
                if let (Ok(next), Ok(mut guard)) = (checked, statuses.write()) {
                    *guard = next;
                }
            }
        }
    }
}

/// Running `seedcrust` service instance exposing TCP/TLS addresses, Ringbuffer, `ScopeState`,
/// `IngestPipeline`, and clean shutdown.
pub struct SeedcrustService {
    pub tcp_addr: SocketAddr,
    pub tls_addr: Option<SocketAddr>,
    pub ring: Arc<RwLock<RingBuffer>>,
    pub pipeline: IngestPipeline,
    pub scope: ScopeState,
    pub runtime_snapshot: Arc<RwLock<SeedcrustRuntimeSnapshot>>,
    pub driver_manager: Arc<Mutex<DriverManager>>,
    /// Driver health, refreshed every second.
    pub driver_status: SharedStatuses,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for SeedcrustService {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl SeedcrustService {
    /// Start `RingBuffer`, `ShmEgress`, `DriverManager`, and TCP/TLS listeners from `cfg` & `root`.
    pub async fn start(
        cfg: SeedcrustConfig,
        root: &CrustRoot,
        ctx: Option<&PluginContext>,
    ) -> Result<Self, String> {
        let rb_path = cfg.ringbuffer_path(root);
        // Startup reads sidecars and scans the open segment: keep it off the async workers.
        let ring_cfg = cfg.ringbuffer.clone();
        let open_path = rb_path.clone();
        let ring = tokio::task::spawn_blocking(move || ring_cfg.open(&open_path))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let ring = Arc::new(RwLock::new(ring));
        let legacy_ring = root.var_data_dir().join("seedcrust").join("ring.bin");
        if legacy_ring.is_file() {
            log_structured(
                "WARN",
                "seedcrust",
                &format!(
                    "{} is no longer used (the ringbuffer is now a directory) and can be deleted",
                    legacy_ring.display()
                ),
            );
        }

        let shm_egress = if cfg.shm.enabled {
            let shm_path = cfg.ensure_shm_path(root)?;
            let egress =
                ShmEgress::create(&shm_path, cfg.shm.slot_count, cfg.shm.slot_data_capacity)
                    .map_err(|e| format!("failed to initialize shm:// egress: {e}"))?;
            Some(Arc::new(egress))
        } else {
            // A ring left by an earlier run would feed readers old Sequences as if they were live.
            let shm_path = cfg.shm_path(root);
            if let Err(err) = std::fs::remove_file(&shm_path)
                && err.kind() != std::io::ErrorKind::NotFound
            {
                log_structured(
                    "WARN",
                    "seedcrust",
                    &format!(
                        "could not remove stale shm:// ring {}: {err}",
                        shm_path.display()
                    ),
                );
            }
            None
        };

        let pipeline = IngestPipeline::new(Arc::clone(&ring), shm_egress);
        let scope = ScopeState::new(ctx);
        let snapshot = SeedcrustRuntimeSnapshot::from_config(&cfg)?;
        if (snapshot.auth.supports_userpass() || snapshot.auth.supports_jwt())
            && !cfg.server.tls_enabled
            && !cfg.server.allow_plaintext_auth
        {
            log_structured(
                "WARN",
                "seedcrust",
                "auth is configured without TLS: only loopback clients can log in; set server.tls_enabled, or server.allow_plaintext_auth to accept clear-text logins",
            );
        }
        let runtime_snapshot = Arc::new(RwLock::new(snapshot));
        let started_iso = current_utc_iso();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let driver_status = SharedStatuses::default();
        let server_state = ServerState {
            drivers: Arc::clone(&driver_status),
            ring: Arc::clone(&ring),
            seq_rx: pipeline.subscribe_seq(),
            scope: scope.clone(),
            config: Arc::clone(&runtime_snapshot),
            connections: Arc::new(RwLock::new(BTreeMap::new())),
            per_ip: Arc::new(StdMutex::new(HashMap::new())),
            next_conn_id: Arc::new(AtomicU64::new(1)),
            started_iso,
        };

        let bind_target = format!("{}:{}", cfg.server.bind_addr, cfg.server.port);
        let tcp_listener = TcpListener::bind(&bind_target)
            .await
            .map_err(|e| format!("failed to bind SeedLink TCP on {bind_target}: {e}"))?;
        let tcp_addr = tcp_listener
            .local_addr()
            .map_err(|e| format!("failed to query TCP local addr: {e}"))?;

        let mut tasks = Vec::new();
        tasks.push(tokio::spawn(run_listener(
            tcp_listener,
            None,
            server_state.clone(),
            shutdown_rx.clone(),
        )));

        let tls_addr = if cfg.server.tls_enabled {
            if cfg.server.tls_cert_path.trim().is_empty()
                || cfg.server.tls_key_path.trim().is_empty()
            {
                return Err(
                    "server.tls_enabled is true but tls_cert_path or tls_key_path is empty"
                        .to_string(),
                );
            }
            let acceptor = build_tls_acceptor(&cfg.server.tls_cert_path, &cfg.server.tls_key_path)?;
            let tls_bind = format!("{}:{}", cfg.server.tls_bind_addr, cfg.server.tls_port);
            let tls_listener = TcpListener::bind(&tls_bind)
                .await
                .map_err(|e| format!("failed to bind SeedLink TLS on {tls_bind}: {e}"))?;
            let bound = tls_listener
                .local_addr()
                .map_err(|e| format!("failed to query TLS local addr: {e}"))?;
            tasks.push(tokio::spawn(run_listener(
                tls_listener,
                Some(acceptor),
                server_state,
                shutdown_rx.clone(),
            )));
            Some(bound)
        } else {
            None
        };

        let driver_manager = Arc::new(Mutex::new(
            DriverManager::start_from_config(&cfg, pipeline.clone())
                .await
                .map_err(|e| e.to_string())?,
        ));

        tasks.push(tokio::spawn(run_health_checks(
            Arc::clone(&driver_manager),
            Arc::clone(&driver_status),
            shutdown_rx.clone(),
        )));

        // Start writeback of new records in small steps, instead of leaving the kernel to dump
        // them all when they expire.
        {
            let flush_ms = cfg.ringbuffer.flush_interval_ms.max(100);
            let ring_flush = Arc::clone(&ring);
            let mut flush_sd = shutdown_rx;
            tasks.push(tokio::spawn(async move {
                let interval = Duration::from_millis(flush_ms);
                loop {
                    tokio::select! {
                        biased;
                        changed = flush_sd.changed() => {
                            // An error means `start` failed after spawning: stop, don't spin.
                            if changed.is_err() || *flush_sd.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(interval) => {
                            let ring = Arc::clone(&ring_flush);
                            let _ = tokio::task::spawn_blocking(move || flush_new_records(&ring)).await;
                        }
                    }
                }
            }));
        }

        Ok(Self {
            tcp_addr,
            tls_addr,
            ring,
            pipeline,
            scope,
            runtime_snapshot,
            driver_manager,
            driver_status,
            shutdown_tx,
            tasks,
        })
    }

    /// Apply a reloaded [`SeedcrustConfig`] and optional [`PluginContext`].
    pub async fn reload(
        &self,
        cfg: &SeedcrustConfig,
        ctx: Option<&PluginContext>,
    ) -> Result<(), String> {
        let next_snap = SeedcrustRuntimeSnapshot::from_config(cfg)?;
        // Before anything changes: an invalid config must leave auth and Drivers as they are.
        DriverManager::validate(cfg).map_err(|e| e.to_string())?;
        if let Ok(mut guard) = self.runtime_snapshot.write() {
            *guard = next_snap;
        }
        if let Some(c) = ctx {
            self.scope.reload_from_context(c);
        }
        let mut drv = self.driver_manager.lock().await;
        drv.reload(cfg).await.map_err(|e| e.to_string())
    }

    /// Gracefully stop Drivers and TCP/TLS listeners, then sync the Ringbuffer and mark it clean.
    pub async fn shutdown(mut self) {
        let deadline = Instant::now() + RING_SYNC_BUDGET;
        let _ = self.shutdown_tx.send(true);
        {
            let mut drv = self.driver_manager.lock().await;
            drv.stop().await;
        }
        for handle in std::mem::take(&mut self.tasks) {
            let _ = handle.await;
        }
        let ring = Arc::clone(&self.ring);
        let shutdown_res = tokio::task::spawn_blocking(move || {
            if let Ok(mut guard) = ring.write() {
                guard.graceful_shutdown_before(deadline)
            } else {
                Ok(())
            }
        })
        .await;
        if let Ok(Err(err)) = shutdown_res {
            log_structured(
                "WARN",
                "seedcrust",
                &format!("ringbuffer graceful shutdown flush error: {err}"),
            );
        }
    }
}
