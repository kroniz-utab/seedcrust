use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::thread;

use arc_swap::ArcSwap;
use crust_auth::Authenticator;
use crust_config::{CliOverride, CrustRoot, ResolveRequest, resolve_config};
use crust_logging::{extract_logging_level, init_daemon_tracing};
use crust_plugin_sdk::{
    PluginContext, PluginHooks, PluginRuntime, ScopeFilter, ScopeRule, ScopedStation,
    log_structured,
};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};

use crate::auth::spawn_jwks_refresh_task;
use crate::config::{ConfigValidationError, FdsnwsConfig};
use crate::dataselect::{HotWaveformCache, spawn_hot_cache_consumer};
use crate::event::{
    EventDriver, EventError, ImportStats, SqlEventDriver, import_quakeml_path,
    resolve_database_url, spawn_quakeml_ingest_task,
};
use crate::index::{
    AvailabilityIndexDriver, IndexError, SqlAvailabilityIndexDriver, spawn_availability_indexer,
};
use crate::server::{build_tls_acceptor, install_rustls_ring_provider, serve_http, serve_tls};
use crate::station::tier2::{load_startup_station_cache, try_load_tier2_from_context};
use crate::station::{StationCache, StationError, spawn_station_cache_watcher};

const DEFAULT_PLUGIN_NAME: &str = "crust-fdsnws";

/// Runtime startup and supervision errors for `crust-fdsnws`.
#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("plugin SDK error: {0}")]
    Sdk(#[from] Box<crust_plugin_sdk::PluginSdkError>),

    #[error("configuration error: {0}")]
    Config(#[from] Box<crust_config::ConfigError>),

    #[error("configuration validation failed: {0}")]
    Validation(#[from] ConfigValidationError),

    #[error("authentication setup error: {0}")]
    Auth(String),

    #[error("event catalog error: {0}")]
    Event(#[from] EventError),

    #[error("TLS setup error: {0}")]
    Tls(String),

    #[error("availability index error: {0}")]
    Index(#[from] IndexError),

    #[error("station inventory error: {0}")]
    Station(#[from] StationError),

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

/// Active CrustComP `Scope` and `AssignStations` visibility state enforced across FDSN endpoints.
#[derive(Debug, Clone, Default)]
pub struct VisibilityState {
    pub assigned_stations: Option<BTreeSet<String>>,
    pub fencing_generation: u64,
    pub scope_rules: Vec<String>,
    pub parsed_scope: Vec<ScopeRule>,
}

impl VisibilityState {
    pub fn set_assigned(&mut self, generation: u64, stations: &[String]) {
        if generation <= self.fencing_generation {
            return;
        }
        self.fencing_generation = generation;
        self.assigned_stations = Some(stations.iter().cloned().collect());
    }

    pub fn unassign(&mut self, generation: u64, stations: &[String]) {
        if generation <= self.fencing_generation {
            return;
        }
        self.fencing_generation = generation;
        let set = self.assigned_stations.get_or_insert_with(BTreeSet::new);
        for s in stations {
            set.remove(s);
        }
    }

    pub fn set_scope(&mut self, rules: &[String]) -> Result<(), String> {
        let parsed = ScopeFilter::parse_rules(rules)?;
        self.scope_rules = rules.to_vec();
        self.parsed_scope = parsed;
        Ok(())
    }

    pub fn allows(&self, network: &str, station: &str, tags: &[String]) -> bool {
        if let Some(assigned) = &self.assigned_stations {
            if assigned.is_empty() {
                return false;
            }
            let dot_id = format!("{network}.{station}");
            let under_id = format!("{network}_{station}");
            if !assigned.contains(&dot_id) && !assigned.contains(&under_id) {
                return false;
            }
        }
        let scoped = ScopedStation {
            network,
            station,
            tags,
        };
        ScopeFilter::matches_parsed(&self.parsed_scope, &scoped)
    }
}

/// Atomic lock-free snapshot of active config, visibility, authenticator, event driver, index driver,
/// archive base directory, dataselect concurrency limiter, optional hot waveform cache,
/// and station inventory cache.
#[derive(Clone)]
pub struct FdsnwsRuntimeSnapshot {
    pub config: FdsnwsConfig,
    pub visibility: VisibilityState,
    pub authenticator: Authenticator,
    pub event_driver: Option<Arc<dyn EventDriver>>,
    pub availability_index: Option<Arc<dyn AvailabilityIndexDriver>>,
    pub base_dir: Option<PathBuf>,
    pub dataselect_semaphore: Arc<Semaphore>,
    pub hot_cache: Option<Arc<HotWaveformCache>>,
    pub station_cache: Option<Arc<StationCache>>,
}

impl fmt::Debug for FdsnwsRuntimeSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FdsnwsRuntimeSnapshot")
            .field("config", &self.config)
            .field("visibility", &self.visibility)
            .field("authenticator", &self.authenticator)
            .field("event_driver", &self.event_driver)
            .field(
                "availability_index",
                &self.availability_index.as_ref().map(|d| d.backend_name()),
            )
            .field("base_dir", &self.base_dir)
            .field(
                "dataselect_semaphore_permits",
                &self.dataselect_semaphore.available_permits(),
            )
            .field("hot_cache_len", &self.hot_cache.as_ref().map(|c| c.len()))
            .field(
                "station_cache",
                &self
                    .station_cache
                    .as_ref()
                    .map(|c| c.snapshot().networks.len()),
            )
            .finish()
    }
}

/// Shared state across HTTP/TLS servers and the dedicated `crust-plugin-sdk` control thread.
pub struct FdsnwsState {
    snapshot: ArcSwap<FdsnwsRuntimeSnapshot>,
    pub requests_total: AtomicU64,
    pub errors_total: AtomicU64,
}

pub type SharedState = Arc<FdsnwsState>;

impl FdsnwsState {
    /// Construct a new shared state initialized with `config` and validated [`Authenticator`].
    pub fn new(config: FdsnwsConfig) -> Result<SharedState, RuntimeError> {
        Self::build(config, None, None, None, None)
    }

    /// Construct a new shared state with an optional [`EventDriver`] attached.
    pub fn with_event_driver(
        config: FdsnwsConfig,
        event_driver: Option<Arc<dyn EventDriver>>,
    ) -> Result<SharedState, RuntimeError> {
        Self::build(config, event_driver, None, None, None)
    }

    /// Construct a new shared state initialized with `config`, validated [`Authenticator`],
    /// and an attached [`AvailabilityIndexDriver`].
    pub fn with_availability_index(
        config: FdsnwsConfig,
        availability_index: Arc<dyn AvailabilityIndexDriver>,
    ) -> Result<SharedState, RuntimeError> {
        Self::build(config, None, Some(availability_index), None, None)
    }

    /// Construct a new shared state with an attached [`AvailabilityIndexDriver`] and archive
    /// `base_dir` for resolving relative `[[archives]]` paths.
    pub fn with_archive_base_dir(
        config: FdsnwsConfig,
        availability_index: Arc<dyn AvailabilityIndexDriver>,
        base_dir: PathBuf,
    ) -> Result<SharedState, RuntimeError> {
        Self::build(config, None, Some(availability_index), Some(base_dir), None)
    }

    /// Construct a new shared state initialized with `config`, validated [`Authenticator`],
    /// and an attached [`StationCache`].
    pub fn with_station_cache(
        config: FdsnwsConfig,
        station_cache: Arc<StationCache>,
    ) -> Result<SharedState, RuntimeError> {
        Self::build(config, None, None, None, Some(station_cache))
    }

    fn build(
        config: FdsnwsConfig,
        event_driver: Option<Arc<dyn EventDriver>>,
        availability_index: Option<Arc<dyn AvailabilityIndexDriver>>,
        base_dir: Option<PathBuf>,
        station_cache: Option<Arc<StationCache>>,
    ) -> Result<SharedState, RuntimeError> {
        let authenticator = Authenticator::from_config(false, &config.auth)
            .map_err(|e| RuntimeError::Auth(e.to_string()))?;
        let dataselect_semaphore = Arc::new(Semaphore::new(
            config.limits.max_concurrent_dataselect.max(1),
        ));
        Ok(Arc::new(Self {
            snapshot: ArcSwap::from_pointee(FdsnwsRuntimeSnapshot {
                config,
                visibility: VisibilityState::default(),
                authenticator,
                event_driver,
                availability_index,
                base_dir,
                dataselect_semaphore,
                hot_cache: None,
                station_cache,
            }),
            requests_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
        }))
    }

    fn update_snapshot(&self, mutator: impl Fn(&mut FdsnwsRuntimeSnapshot)) {
        self.snapshot.rcu(|current| {
            let mut next = (**current).clone();
            mutator(&mut next);
            next
        });
    }

    /// Atomically attach or replace the active [`EventDriver`] in the snapshot.
    pub fn set_event_driver(&self, event_driver: Option<Arc<dyn EventDriver>>) {
        self.update_snapshot(|s| s.event_driver = event_driver.clone());
    }

    /// Lock-free load of the active configuration, visibility, authenticator, event, index, and station snapshot.
    pub fn snapshot(&self) -> Arc<FdsnwsRuntimeSnapshot> {
        self.snapshot.load_full()
    }

    /// Atomically replace or clear the active [`AvailabilityIndexDriver`].
    pub fn set_availability_index(
        &self,
        availability_index: Option<Arc<dyn AvailabilityIndexDriver>>,
    ) {
        self.update_snapshot(|s| s.availability_index = availability_index.clone());
    }

    /// Atomically set or clear the archive `base_dir` used to resolve relative `[[archives]]` paths.
    pub fn set_base_dir(&self, base_dir: Option<PathBuf>) {
        self.update_snapshot(|s| s.base_dir = base_dir.clone());
    }

    /// Atomically attach or clear the active [`HotWaveformCache`].
    pub fn set_hot_cache(&self, hot_cache: Option<Arc<HotWaveformCache>>) {
        self.update_snapshot(|s| s.hot_cache = hot_cache.clone());
    }

    /// Atomically replace or clear the active [`StationCache`].
    pub fn set_station_cache(&self, station_cache: Option<Arc<StationCache>>) {
        self.update_snapshot(|s| s.station_cache = station_cache.clone());
    }

    /// Atomically replace the active [`FdsnwsConfig`] and rebuilt [`Authenticator`] while
    /// preserving current visibility rules, event driver, attached index driver, base
    /// directory, and station cache, and syncing [`HotWaveformCache`] retention/clearing across
    /// `hot_cache_secs` transitions.
    pub fn update_config(&self, config: FdsnwsConfig) -> Result<(), String> {
        let authenticator = Authenticator::from_config(false, &config.auth)
            .map_err(|e| format!("invalid [auth] configuration: {e}"))?;
        let disable_hot_cache = !config.realtime.enabled || config.realtime.hot_cache_secs == 0;
        let new_retention_secs = config.realtime.hot_cache_secs;
        self.update_snapshot(|current| {
            if let Some(cache) = current.hot_cache.as_ref() {
                cache.set_retention_secs(new_retention_secs);
                if disable_hot_cache {
                    cache.clear();
                }
            }
            if disable_hot_cache {
                current.hot_cache = None;
            }
            if config.limits.max_concurrent_dataselect
                != current.config.limits.max_concurrent_dataselect
            {
                current.dataselect_semaphore = Arc::new(Semaphore::new(
                    config.limits.max_concurrent_dataselect.max(1),
                ));
            }
            current.config = config.clone();
            current.authenticator = authenticator.clone();
        });
        Ok(())
    }

    /// Atomically mutate the active [`VisibilityState`] via read-copy-update.
    pub fn update_visibility(&self, mutator: impl Fn(&mut VisibilityState)) {
        self.update_snapshot(|current| mutator(&mut current.visibility));
    }
}

/// [`PluginHooks`] bridge forwarding CrustComP control RPCs into [`SharedState`] and Tokio channels.
pub struct FdsnwsHooks {
    plugin_name: String,
    state: SharedState,
    reload_tx: watch::Sender<u64>,
    shutdown_tx: watch::Sender<bool>,
}

impl FdsnwsHooks {
    pub fn new(
        plugin_name: impl Into<String>,
        state: SharedState,
        reload_tx: watch::Sender<u64>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        Self {
            plugin_name: plugin_name.into(),
            state,
            reload_tx,
            shutdown_tx,
        }
    }
}

impl PluginHooks for FdsnwsHooks {
    fn on_reload(&mut self, ctx: &PluginContext) -> Result<(), String> {
        let cfg: FdsnwsConfig = ctx
            .config()
            .deserialize()
            .map_err(|e| format!("invalid crust-fdsnws config: {e}"))?;
        cfg.validate()
            .map_err(|e| format!("crust-fdsnws config validation failed: {e}"))?;
        self.state.update_config(cfg)?;
        let next = self.reload_tx.borrow().wrapping_add(1);
        let _ = self.reload_tx.send(next);
        log_structured(
            "INFO",
            &self.plugin_name,
            "reloaded crust-fdsnws configuration",
        );
        Ok(())
    }

    fn on_assign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        self.state
            .update_visibility(|vis| vis.set_assigned(generation, stations));
        log_structured(
            "INFO",
            &self.plugin_name,
            &format!(
                "assigned {} station(s) at generation {generation}",
                stations.len()
            ),
        );
        Ok(())
    }

    fn on_unassign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        self.state
            .update_visibility(|vis| vis.unassign(generation, stations));
        log_structured(
            "INFO",
            &self.plugin_name,
            &format!(
                "unassigned {} station(s) at generation {generation}",
                stations.len()
            ),
        );
        Ok(())
    }

    fn on_scope_filter(&mut self, rules: &[String]) -> Result<(), String> {
        let parsed = ScopeFilter::parse_rules(rules)?;
        self.state.update_visibility(|vis| {
            vis.scope_rules = rules.to_vec();
            vis.parsed_scope = parsed.clone();
        });
        log_structured(
            "INFO",
            &self.plugin_name,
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
        self.state
            .snapshot()
            .visibility
            .allows(network, station, tags)
    }

    fn on_shutdown(&mut self) {
        log_structured(
            "INFO",
            &self.plugin_name,
            "shutdown requested via plugin runtime",
        );
        let _ = self.shutdown_tx.send(true);
    }
}

/// Resolve the active plugin name from `CRUSTCOMP_PLUGIN_NAME`, defaulting to `"crust-fdsnws"`.
pub fn resolve_plugin_name() -> String {
    match std::env::var("CRUSTCOMP_PLUGIN_NAME") {
        Ok(val) if !val.trim().is_empty() => val,
        _ => DEFAULT_PLUGIN_NAME.to_string(),
    }
}

/// Resolve `$CRUSTCOMP_ROOT`-relative paths against `root.path()`.
fn resolve_root_path(root: &CrustRoot, raw: &str) -> PathBuf {
    let p = Path::new(raw.trim());
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        root.path().join(p)
    }
}

/// Run the offline `crust-fdsnws event import <path>` CLI command against `[events].database_url`.
pub fn run_event_import(
    root_override: Option<&Path>,
    overrides: &[String],
    import_path: &Path,
) -> Result<ImportStats, RuntimeError> {
    install_rustls_ring_provider();
    let plugin_name = resolve_plugin_name();
    let root = CrustRoot::resolve(root_override)?;
    let parsed: Vec<CliOverride> = overrides
        .iter()
        .map(|s| CliOverride::parse(s))
        .collect::<Result<Vec<_>, _>>()?;
    let req = ResolveRequest::new(&plugin_name).with_overrides(parsed);
    let resolved = resolve_config(&root, &req)?;
    let cfg: FdsnwsConfig = resolved.deserialize()?;
    let db_url = resolve_database_url(root.path(), &cfg.events.database_url);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let stats = rt.block_on(async {
        let driver = SqlEventDriver::connect(&db_url).await?;
        import_quakeml_path(&driver, import_path, &cfg.events).await
    })?;
    Ok(stats)
}

/// Run the full `crust-fdsnws` daemon using optional `--root` and `--set KEY=VALUE` overrides.
pub fn run_fdsnws(root_override: Option<&Path>, overrides: &[String]) -> Result<(), RuntimeError> {
    install_rustls_ring_provider();
    let plugin_name = resolve_plugin_name();
    let root = CrustRoot::resolve(root_override)?;
    run_fdsnws_with_root(root, &plugin_name, overrides)
}

/// Run the full `crust-fdsnws` daemon against an explicit [`CrustRoot`].
pub fn run_fdsnws_with_root(
    root: CrustRoot,
    plugin_name: &str,
    overrides: &[String],
) -> Result<(), RuntimeError> {
    install_rustls_ring_provider();
    fs::create_dir_all(root.var_run_dir())?;

    let ctx = PluginContext::load_with_root(root.clone(), plugin_name)?;
    let (cfg, log_level) = if overrides.is_empty() {
        let cfg: FdsnwsConfig = ctx.config().deserialize()?;
        let level = extract_logging_level(ctx.config());
        (cfg, level)
    } else {
        let parsed: Vec<CliOverride> = overrides
            .iter()
            .map(|s| CliOverride::parse(s))
            .collect::<Result<Vec<_>, _>>()?;
        let req = ResolveRequest::new(plugin_name).with_overrides(parsed);
        let resolved = resolve_config(&root, &req)?;
        let cfg: FdsnwsConfig = resolved.deserialize()?;
        let level = extract_logging_level(&resolved);
        (cfg, level)
    };
    init_daemon_tracing(log_level.as_deref());
    cfg.validate()?;

    let startup_tier2 = if cfg.services.station {
        let inventory_dir = resolve_root_path(&root, &cfg.inventory.inventory_dir);
        Some(try_load_tier2_from_context(&ctx, &inventory_dir))
    } else {
        None
    };

    let state = FdsnwsState::new(cfg.clone())?;
    state.set_base_dir(Some(root.path().to_path_buf()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (reload_tx, reload_rx) = watch::channel(0u64);

    let hooks = FdsnwsHooks::new(
        plugin_name,
        Arc::clone(&state),
        reload_tx,
        shutdown_tx.clone(),
    );
    let mut plugin_runtime = PluginRuntime::with_hooks(ctx, Box::new(hooks))?;
    plugin_runtime.bind()?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let mut handles = Vec::new();
    {
        let _guard = rt.enter();
        handles.push(spawn_jwks_refresh_task(
            plugin_name.to_string(),
            Arc::clone(&state),
            reload_rx.clone(),
            shutdown_rx.clone(),
        ));
    }

    if cfg.services.availability || cfg.services.dataselect || cfg.services.station {
        let driver_impl = rt.block_on(SqlAvailabilityIndexDriver::connect(
            &cfg.index,
            Some(root.path()),
        ))?;
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);
        state.set_availability_index(Some(Arc::clone(&driver)));
        let _guard = rt.enter();
        handles.push(spawn_availability_indexer(
            plugin_name.to_string(),
            Some(root.path().to_path_buf()),
            Arc::clone(&state),
            driver,
            reload_rx.clone(),
            shutdown_rx.clone(),
        ));
    }

    if cfg.services.dataselect {
        let hot_cache = Arc::new(HotWaveformCache::new(cfg.realtime.hot_cache_secs));
        if cfg.realtime.enabled && cfg.realtime.hot_cache_secs > 0 {
            state.set_hot_cache(Some(Arc::clone(&hot_cache)));
        }
        let _guard = rt.enter();
        handles.push(spawn_hot_cache_consumer(
            plugin_name.to_string(),
            Some(root.path().to_path_buf()),
            Arc::clone(&state),
            hot_cache,
            reload_rx.clone(),
            shutdown_rx.clone(),
        ));
    }

    if cfg.services.station {
        let inventory_dir = resolve_root_path(&root, &cfg.inventory.inventory_dir);
        let cache_path = resolve_root_path(&root, &cfg.inventory.cache_path);
        let station_cache =
            load_startup_station_cache(plugin_name, inventory_dir, cache_path, startup_tier2);
        state.set_station_cache(Some(Arc::clone(&station_cache)));
        let _guard = rt.enter();
        handles.push(spawn_station_cache_watcher(
            plugin_name.to_string(),
            Some(root.path().to_path_buf()),
            Arc::clone(&state),
            station_cache,
            reload_rx,
            shutdown_rx.clone(),
        ));
    }

    if cfg.services.event {
        let db_url = resolve_database_url(root.path(), &cfg.events.database_url);
        let driver = rt.block_on(SqlEventDriver::connect(&db_url))?;
        let driver_arc: Arc<dyn EventDriver> = Arc::new(driver);
        state.set_event_driver(Some(Arc::clone(&driver_arc)));
        let quakeml_dir = resolve_root_path(&root, &cfg.events.quakeml_dir);
        let _guard = rt.enter();
        handles.push(spawn_quakeml_ingest_task(
            plugin_name.to_string(),
            Arc::clone(&state),
            driver_arc,
            quakeml_dir,
            shutdown_rx.clone(),
        ));
    }

    if cfg.http.enabled {
        let http_listener = rt.block_on(TcpListener::bind(&cfg.http.bind))?;
        let local_addr = http_listener.local_addr()?;
        log_structured(
            "INFO",
            plugin_name,
            &format!("FDSNWS HTTP listener bound on http://{local_addr}"),
        );
        let http_state = Arc::clone(&state);
        let http_shutdown = shutdown_rx.clone();
        let pname = plugin_name.to_string();
        handles.push(rt.spawn(async move {
            if let Err(err) = serve_http(http_listener, http_state, http_shutdown).await {
                log_structured("ERROR", &pname, &format!("HTTP listener exited: {err}"));
            }
        }));
    }

    if cfg.tls.enabled {
        let acceptor = build_tls_acceptor(&cfg.tls.cert_path, &cfg.tls.key_path, cfg.tls.http2)
            .map_err(RuntimeError::Tls)?;
        let tls_listener = rt.block_on(TcpListener::bind(&cfg.tls.bind))?;
        let local_addr = tls_listener.local_addr()?;
        log_structured(
            "INFO",
            plugin_name,
            &format!(
                "FDSNWS TLS listener bound on https://{local_addr} (http2={})",
                cfg.tls.http2
            ),
        );
        let tls_state = Arc::clone(&state);
        let tls_shutdown = shutdown_rx.clone();
        let pname = plugin_name.to_string();
        handles.push(rt.spawn(async move {
            if let Err(err) = serve_tls(tls_listener, acceptor, tls_state, tls_shutdown).await {
                log_structured("ERROR", &pname, &format!("TLS listener exited: {err}"));
            }
        }));
    }

    let sdk_thread = thread::Builder::new()
        .name("crust-plugin-sdk".to_string())
        .spawn(move || plugin_runtime.run().map_err(Box::new))?;

    let sdk_res = sdk_thread
        .join()
        .map_err(|_| std::io::Error::other("plugin SDK thread panicked"))?;

    let _ = shutdown_tx.send(true);
    rt.block_on(async {
        for handle in handles {
            let _ = handle.await;
        }
    });

    sdk_res?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_state_enforces_fencing_generation_and_scope_rules() {
        let mut vis = VisibilityState::default();
        assert!(vis.allows("IU", "ANMO", &[]));

        vis.set_assigned(2, &["IU.ANMO".to_string(), "GE_BER".to_string()]);
        assert!(vis.allows("IU", "ANMO", &[]));
        assert!(vis.allows("GE", "BER", &[]));
        assert!(!vis.allows("IU", "HRV", &[]));

        // Stale generation is ignored
        vis.set_assigned(1, &["IU.HRV".to_string()]);
        assert!(vis.allows("IU", "ANMO", &[]));
        assert!(!vis.allows("IU", "HRV", &[]));

        // Newer generation unassign removes station
        vis.unassign(3, &["IU.ANMO".to_string()]);
        assert!(!vis.allows("IU", "ANMO", &[]));
        assert!(vis.allows("GE", "BER", &[]));

        // Scope filter intersects with assigned stations
        vis.set_scope(&["net:IU".to_string()]).unwrap();
        assert!(!vis.allows("GE", "BER", &[]));
    }

    #[test]
    fn hooks_bridge_assignment_scope_and_shutdown_into_state_and_watch() {
        let state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
        let (reload_tx, _reload_rx) = watch::channel(0u64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut hooks =
            FdsnwsHooks::new("crust-fdsnws", Arc::clone(&state), reload_tx, shutdown_tx);

        hooks
            .on_assign_stations(1, &["IU.ANMO".to_string()])
            .unwrap();
        assert!(hooks.allows_station(&[], "IU", "ANMO", &[]));
        assert!(!hooks.allows_station(&[], "GE", "BER", &[]));

        hooks.on_scope_filter(&["net:IU".to_string()]).unwrap();
        assert!(hooks.allows_station(&[], "IU", "ANMO", &[]));

        hooks
            .on_unassign_stations(2, &["IU.ANMO".to_string()])
            .unwrap();
        assert!(!hooks.allows_station(&[], "IU", "ANMO", &[]));

        assert!(!*shutdown_rx.borrow());
        hooks.on_shutdown();
        assert!(*shutdown_rx.borrow());
    }

    #[test]
    fn startup_station_loader_uses_tier2_without_writing_cache_and_falls_back_when_stale() {
        use std::time::{Duration, SystemTime};

        use crust_config::init_root;
        use crust_inventory::sync_response_inventory;
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();
        fs::create_dir_all(root.plugins_dir().join("crust-fdsnws")).unwrap();
        fs::write(
            root.plugins_dir().join("crust-fdsnws/plugin.toml"),
            "name = \"crust-fdsnws\"\n",
        )
        .unwrap();

        let xml_path = root.inventory_dir().join("iu.xml");
        fs::write(
            &xml_path,
            r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>Test</Source>
  <Created>2024-06-01T00:00:00Z</Created>
  <Network code="IU" startDate="1988-01-01T00:00:00Z">
    <Station code="ANMO" startDate="1990-01-01T00:00:00Z">
      <Latitude>34.95</Latitude><Longitude>-106.46</Longitude><Elevation>1820.0</Elevation>
      <Site><Name>Albuquerque</Name></Site>
      <Channel code="BHZ" locationCode="00" startDate="2010-01-01T00:00:00Z">
        <Latitude>34.95</Latitude><Longitude>-106.46</Longitude><Elevation>1820.0</Elevation>
        <Depth>100.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>20.0</SampleRate>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
"#,
        )
        .unwrap();

        let report = sync_response_inventory(&root).unwrap();
        let base_time = SystemTime::now() - Duration::from_secs(10);
        fs::File::open(&xml_path)
            .unwrap()
            .set_modified(base_time)
            .unwrap();
        fs::File::open(&report.cache_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(2))
            .unwrap();

        let ctx = PluginContext::load_with_root(root.clone(), DEFAULT_PLUGIN_NAME).unwrap();
        let cfg = FdsnwsConfig::default();
        let inv_dir = resolve_root_path(&root, &cfg.inventory.inventory_dir);
        let cache_path = resolve_root_path(&root, &cfg.inventory.cache_path);

        // 1. Fresh Tier 2 loads without creating station-cache.rkyv.
        let outcome = try_load_tier2_from_context(&ctx, &inv_dir);
        let cache = load_startup_station_cache(
            DEFAULT_PLUGIN_NAME,
            inv_dir.clone(),
            cache_path.clone(),
            Some(outcome),
        );
        assert_eq!(cache.snapshot().counts(), (1, 1, 1));
        assert!(!cache_path.exists());
        assert_eq!(cache.inventory_dir(), Some(inv_dir.as_path()));
        assert_eq!(cache.cache_path(), Some(cache_path.as_path()));

        // 2. Stale Tier 2 falls back to load_or_build() and persists station-cache.rkyv.
        fs::File::open(&xml_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(10))
            .unwrap();
        let stale_outcome = try_load_tier2_from_context(&ctx, &inv_dir);
        let fallback_cache = load_startup_station_cache(
            DEFAULT_PLUGIN_NAME,
            inv_dir,
            cache_path.clone(),
            Some(stale_outcome),
        );
        assert_eq!(fallback_cache.snapshot().counts(), (1, 1, 1));
        assert!(cache_path.is_file());
    }
}
