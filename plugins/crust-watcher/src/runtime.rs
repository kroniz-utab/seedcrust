use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::thread;

use crust_config::CrustRoot;
use crust_logging::{extract_logging_level, init_daemon_tracing};
use crust_plugin_sdk::{PluginContext, PluginHooks, PluginRuntime, log_structured};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::WatcherConfig;
use crate::http::{SharedStore, build_router};
use crate::ingest::{flush_if_dirty, run_persistence_loop, run_target_loop_with_local};
use crate::local_seedcrust::{LocalSeedcrust, waiting_reason};
use crate::persistence::{load_state, state_file_path};
use crate::state::{InventoryLookup, WatcherStore};

const PLUGIN_NAME: &str = "crust-watcher";

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("plugin SDK error: {0}")]
    Sdk(#[from] Box<crust_plugin_sdk::PluginSdkError>),

    #[error("configuration error: {0}")]
    Config(#[from] Box<crust_config::ConfigError>),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<crust_plugin_sdk::PluginSdkError> for RuntimeError {
    fn from(err: crust_plugin_sdk::PluginSdkError) -> Self {
        Self::Sdk(Box::new(err))
    }
}

impl From<crust_config::ConfigError> for RuntimeError {
    fn from(err: crust_config::ConfigError) -> Self {
        Self::Config(Box::new(err))
    }
}

/// [`PluginHooks`] bridge forwarding CrustComP control RPCs into [`SharedStore`] and Tokio channels.
pub struct WatcherHooks {
    store: SharedStore,
    reload_tx: watch::Sender<u64>,
    shutdown_tx: watch::Sender<bool>,
}

impl WatcherHooks {
    pub fn new(
        store: SharedStore,
        reload_tx: watch::Sender<u64>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        Self {
            store,
            reload_tx,
            shutdown_tx,
        }
    }
}

impl PluginHooks for WatcherHooks {
    fn degraded(&self) -> Option<String> {
        waiting_reason()
    }

    fn on_reload(&mut self, ctx: &PluginContext) -> Result<(), String> {
        let mut cfg: WatcherConfig = ctx
            .config()
            .deserialize()
            .map_err(|e| format!("invalid crust-watcher config: {e}"))?;
        cfg.apply_env_overrides();
        let inv = InventoryLookup::from_context(ctx);
        {
            let mut guard = self
                .store
                .write()
                .map_err(|_| "watcher state lock poisoned".to_string())?;
            guard.update_config_and_inventory(cfg, inv);
        }
        let next = self.reload_tx.borrow().wrapping_add(1);
        let _ = self.reload_tx.send(next);
        log_structured("INFO", PLUGIN_NAME, "reloaded watcher config and inventory");
        Ok(())
    }

    fn on_assign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        let mut guard = self
            .store
            .write()
            .map_err(|_| "watcher state lock poisoned".to_string())?;
        guard.visibility.set_assigned(generation, stations);
        log_structured(
            "INFO",
            PLUGIN_NAME,
            &format!(
                "assigned {} station(s) at generation {generation}",
                stations.len()
            ),
        );
        Ok(())
    }

    fn on_unassign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        let mut guard = self
            .store
            .write()
            .map_err(|_| "watcher state lock poisoned".to_string())?;
        guard.visibility.unassign(generation, stations);
        log_structured(
            "INFO",
            PLUGIN_NAME,
            &format!(
                "unassigned {} station(s) at generation {generation}",
                stations.len()
            ),
        );
        Ok(())
    }

    fn on_scope_filter(&mut self, rules: &[String]) -> Result<(), String> {
        let mut guard = self
            .store
            .write()
            .map_err(|_| "watcher state lock poisoned".to_string())?;
        guard.visibility.set_scope(rules)?;
        log_structured(
            "INFO",
            PLUGIN_NAME,
            &format!("updated scope filter ({} rule(s))", rules.len()),
        );
        Ok(())
    }

    fn allows_station(
        &self,
        _rules: &[String],
        network: &str,
        station: &str,
        tags: &[String],
    ) -> bool {
        let Ok(guard) = self.store.read() else {
            return false;
        };
        guard.visibility.allows(network, station, tags)
    }

    fn on_shutdown(&mut self) {
        log_structured("INFO", PLUGIN_NAME, "shutdown requested via plugin runtime");
        let _ = self.shutdown_tx.send(true);
    }
}

/// Run the full `crust-watcher` daemon using the root found by [`CrustRoot::resolve`].
pub fn run_watcher() -> Result<(), RuntimeError> {
    let root = CrustRoot::resolve(None)?;
    run_watcher_with_root(root)
}

/// Run the full `crust-watcher` daemon against an explicit [`CrustRoot`].
pub fn run_watcher_with_root(root: CrustRoot) -> Result<(), RuntimeError> {
    fs::create_dir_all(root.var_run_dir())?;
    let state_path = state_file_path(&root);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let default_shm_path = root.shm_dir().join("seedcrust-waveforms.shm");

    let sup_root = root.clone();
    let ctx = PluginContext::load_with_root(root, PLUGIN_NAME)?;
    let log_level = extract_logging_level(ctx.config());
    init_daemon_tracing(log_level.as_deref());
    let mut cfg: WatcherConfig = ctx.config().deserialize()?;
    cfg.apply_env_overrides();
    let inv = InventoryLookup::from_context(&ctx);

    let mut store_inner = WatcherStore::new(cfg.clone(), inv);
    match load_state(&state_path) {
        Ok(Some(persisted)) => {
            let count = persisted.streams.len();
            store_inner.restore_from_persistence(persisted);
            log_structured(
                "INFO",
                PLUGIN_NAME,
                &format!("restored {count} stream(s) from {}", state_path.display()),
            );
        }
        Ok(None) => {}
        Err(e) => {
            log_structured(
                "WARN",
                PLUGIN_NAME,
                &format!("ignoring corrupt state file {}: {e}", state_path.display()),
            );
        }
    }

    let store: SharedStore = Arc::new(RwLock::new(store_inner));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (reload_tx, reload_rx) = watch::channel(0u64);

    let hooks = WatcherHooks::new(Arc::clone(&store), reload_tx, shutdown_tx.clone());
    let mut plugin_runtime = PluginRuntime::with_hooks(ctx, Box::new(hooks))?;
    plugin_runtime.bind()?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let listener = rt.block_on(TcpListener::bind(&cfg.http.bind))?;
    let local_addr = listener.local_addr()?;
    log_structured(
        "INFO",
        PLUGIN_NAME,
        &format!("HTTP API listening on http://{local_addr}"),
    );

    let http_store = Arc::clone(&store);
    let mut http_shutdown = shutdown_rx.clone();
    let http_handle = rt.spawn(async move {
        let app = build_router(http_store);
        if let Err(e) = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                while !*http_shutdown.borrow() {
                    if http_shutdown.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await
        {
            log_structured("ERROR", PLUGIN_NAME, &format!("HTTP server error: {e}"));
        }
    });

    let sup_store = Arc::clone(&store);
    let sup_shutdown = shutdown_rx.clone();
    let sup_shm = default_shm_path.clone();
    let sup_handle = rt.spawn(async move {
        run_target_supervisor(sup_store, sup_root, sup_shm, reload_rx, sup_shutdown).await;
    });

    let persist_store = Arc::clone(&store);
    let persist_shutdown = shutdown_rx.clone();
    let persist_interval = cfg.polling.persist_interval_secs;
    let persist_path = state_path.clone();
    let persist_handle = rt.spawn(async move {
        run_persistence_loop(
            persist_path,
            persist_interval,
            persist_store,
            persist_shutdown,
        )
        .await;
    });

    let sdk_thread = thread::Builder::new()
        .name("crust-plugin-sdk".to_string())
        .spawn(move || plugin_runtime.run().map_err(Box::new))?;

    let sdk_res = sdk_thread
        .join()
        .map_err(|_| std::io::Error::other("plugin SDK thread panicked"))?;

    let _ = shutdown_tx.send(true);
    rt.block_on(async {
        let _ = http_handle.await;
        let _ = sup_handle.await;
        let _ = persist_handle.await;
    });
    flush_if_dirty(&state_path, &store);
    sdk_res?;
    Ok(())
}

async fn run_target_supervisor(
    store: SharedStore,
    root: CrustRoot,
    default_shm_path: PathBuf,
    mut reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let (targets, polling) = {
            let Ok(guard) = store.read() else {
                break;
            };
            (guard.config.targets.clone(), guard.config.polling.clone())
        };

        // Read again on every reload: `seedcrust` may have been enabled or disabled.
        let local = LocalSeedcrust::find(&root);
        let (gen_stop_tx, gen_stop_rx) = watch::channel(false);
        let mut handles = Vec::with_capacity(targets.len());
        for target in targets {
            let t_store = Arc::clone(&store);
            let t_shm = default_shm_path.clone();
            let t_poll = polling.clone();
            let t_stop = gen_stop_rx.clone();
            let t_local = local.clone();
            handles.push(tokio::spawn(async move {
                run_target_loop_with_local(target, t_shm, t_poll, t_store, t_stop, t_local).await;
            }));
        }

        tokio::select! {
            _ = shutdown_rx.changed() => {
                let _ = gen_stop_tx.send(true);
                for h in handles {
                    let _ = h.await;
                }
                break;
            }
            changed = reload_rx.changed() => {
                let _ = gen_stop_tx.send(true);
                for h in handles {
                    let _ = h.await;
                }
                if changed.is_err() {
                    break;
                }
            }
        }
    }
}
