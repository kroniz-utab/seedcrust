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
use crate::index::scanner::{ScanSettings, reconcile_all};
use crate::index::{
    AvailabilityIndexDriver, AvailabilitySpanCache, IndexError, ResolvedArchiveRoot, ScanReport,
    SqlAvailabilityIndexDriver, span_cache_allowed_for_backend, spawn_availability_indexer,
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
/// archive base directory, dataselect and station concurrency limiters, optional hot waveform cache,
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
    pub station_semaphore: Arc<Semaphore>,
    pub hot_cache: Option<Arc<HotWaveformCache>>,
    pub station_cache: Option<Arc<StationCache>>,
    pub span_cache: Option<Arc<AvailabilitySpanCache>>,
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
            .field(
                "station_semaphore_permits",
                &self.station_semaphore.available_permits(),
            )
            .field("hot_cache_len", &self.hot_cache.as_ref().map(|c| c.len()))
            .field(
                "station_cache",
                &self
                    .station_cache
                    .as_ref()
                    .map(|c| c.snapshot().networks.len()),
            )
            .field(
                "span_cache_len",
                &self
                    .span_cache
                    .as_ref()
                    .and_then(|c| c.snapshot())
                    .map(|s| s.len()),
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
        let station_semaphore =
            Arc::new(Semaphore::new(config.limits.max_concurrent_station.max(1)));
        Ok(Arc::new(Self {
            snapshot: ArcSwap::from_pointee(FdsnwsRuntimeSnapshot {
                config,
                visibility: VisibilityState::default(),
                authenticator,
                event_driver,
                availability_index,
                base_dir,
                dataselect_semaphore,
                station_semaphore,
                hot_cache: None,
                station_cache,
                span_cache: None,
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

    /// Atomically attach or clear the active [`AvailabilitySpanCache`].
    pub fn set_span_cache(&self, span_cache: Option<Arc<AvailabilitySpanCache>>) {
        self.update_snapshot(|s| s.span_cache = span_cache.clone());
    }

    /// Atomically replace the active [`FdsnwsConfig`] and rebuilt [`Authenticator`] while
    /// preserving current visibility rules, event driver, attached index driver, base
    /// directory, and station cache, and syncing [`HotWaveformCache`] retention/clearing across
    /// `hot_cache_secs` transitions.
    pub fn update_config(&self, config: FdsnwsConfig) -> Result<(), String> {
        let authenticator = Authenticator::from_config(false, &config.auth)
            .map_err(|e| format!("invalid [auth] configuration: {e}"))?
            .with_nonce_uses_of(&self.snapshot().authenticator);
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
            if config.limits.max_concurrent_station != current.config.limits.max_concurrent_station
            {
                current.station_semaphore =
                    Arc::new(Semaphore::new(config.limits.max_concurrent_station.max(1)));
            }
            if let Some(span_cache) = current.span_cache.as_ref() {
                let backend_allowed = current.availability_index.as_ref().is_some_and(|d| {
                    span_cache_allowed_for_backend(d.backend_name(), &config.index)
                });
                if !backend_allowed || config.index.span_cache_max_rows == 0 {
                    span_cache.clear();
                } else if let Some(existing) = span_cache.snapshot()
                    && existing.len() > config.index.span_cache_max_rows
                {
                    span_cache.clear();
                }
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

fn resolve_offline_config(
    root_override: Option<&Path>,
    overrides: &[String],
) -> Result<(CrustRoot, FdsnwsConfig), RuntimeError> {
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
    Ok((root, cfg))
}

/// Run the offline `crust-fdsnws event import <path>` CLI command against `[events].database_url`.
pub fn run_event_import(
    root_override: Option<&Path>,
    overrides: &[String],
    import_path: &Path,
) -> Result<ImportStats, RuntimeError> {
    let (root, cfg) = resolve_offline_config(root_override, overrides)?;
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

/// Run the offline `crust-fdsnws index sync` CLI command against configured `[[archives]]`
/// and `[index].database_url`.
pub fn run_index_sync(
    root_override: Option<&Path>,
    overrides: &[String],
) -> Result<ScanReport, RuntimeError> {
    let (root, cfg) = resolve_offline_config(root_override, overrides)?;
    cfg.validate()?;
    let roots = ResolvedArchiveRoot::from_configs(&cfg.archives, Some(root.path()));
    let default_archive_path = resolve_root_path(&root, "var/data/archive");
    for r in &roots {
        match fs::symlink_metadata(&r.root_path) {
            Ok(_) => {
                fs::read_dir(&r.root_path).map_err(|e| {
                    std::io::Error::new(e.kind(), format!("{}: {e}", r.root_path.display()))
                })?;
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && cfg.archives.len() == 1
                    && r.name == "default"
                    && r.root_path == default_archive_path => {}
            Err(e) => {
                return Err(std::io::Error::new(
                    e.kind(),
                    format!("{}: {e}", r.root_path.display()),
                )
                .into());
            }
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let report = rt.block_on(async {
        let driver_impl =
            SqlAvailabilityIndexDriver::connect(&cfg.index, Some(root.path())).await?;
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);
        let report =
            reconcile_all(&driver, &roots, ScanSettings::first_scan(&cfg.index), None).await?;
        driver.checkpoint().await?;
        Ok::<ScanReport, IndexError>(report)
    })?;
    Ok(report)
}

/// Summary statistics returned by the offline `crust-fdsnws station sync` CLI command.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StationSyncStats {
    pub networks: usize,
    pub stations: usize,
    pub channels: usize,
    pub unique_responses: usize,
}

/// Run the offline `crust-fdsnws station sync` CLI command to pre-build `[inventory].cache_path`
/// from `[inventory].inventory_dir`.
pub fn run_station_sync(
    root_override: Option<&Path>,
    overrides: &[String],
) -> Result<StationSyncStats, RuntimeError> {
    let (root, cfg) = resolve_offline_config(root_override, overrides)?;
    cfg.validate()?;
    let inventory_dir = resolve_root_path(&root, &cfg.inventory.inventory_dir);
    let cache_path = resolve_root_path(&root, &cfg.inventory.cache_path);

    if let Err(source) = fs::read_dir(&inventory_dir) {
        return Err(RuntimeError::Station(StationError::Io {
            path: inventory_dir,
            source,
        }));
    }

    let data = StationCache::build_from_dir(&inventory_dir)?;
    StationCache::save_atomic(&cache_path, &data)?;
    let (networks, stations, channels) = data.counts();
    Ok(StationSyncStats {
        networks,
        stations,
        channels,
        unique_responses: data.response_blobs.len(),
    })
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
        let span_cache = Arc::new(AvailabilitySpanCache::new());
        state.set_span_cache(Some(span_cache));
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

    fn make_test_root() -> (tempfile::TempDir, CrustRoot) {
        let dir = tempfile::TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        crust_config::init_root(&root).unwrap();
        (dir, root)
    }

    fn write_sds_mseed_file(archive_dir: &Path) {
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};

        let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
        let start = NsTime::parse_str("2024-06-01T00:00:00Z").unwrap();
        let mut opts = PackOptions::new(sid, start, 20.0);
        opts.encoding = Encoding::Int32;
        opts.record_len = 512;
        let samples: Vec<i32> = (0..100).collect();
        let (recs, packed) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
        assert_eq!(packed, 100);
        let mut bytes = Vec::new();
        for mut rec in recs {
            rec[6] = b'D';
            bytes.extend_from_slice(&rec);
        }

        let sds_file = archive_dir.join("2024/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2024.153");
        fs::create_dir_all(sds_file.parent().unwrap()).unwrap();
        fs::write(&sds_file, bytes).unwrap();
    }

    #[test]
    fn run_index_sync_reconciles_sds_archive_is_idempotent_and_creates_no_socket() {
        let (_dir, root) = make_test_root();
        let archive_dir = root.path().join("var/data/archive");
        write_sds_mseed_file(&archive_dir);

        let first = run_index_sync(Some(root.path()), &[]).unwrap();
        assert_eq!(first.files_seen, 1);
        assert_eq!(first.files_reindexed, 1);
        assert_eq!(first.files_skipped_unchanged, 0);
        assert_eq!(first.files_appended, 0);
        assert_eq!(first.files_deleted, 0);

        let db_path = root.path().join("var/data/crust-fdsnws/availability.db");
        assert!(db_path.is_file());
        assert!(!root.var_run_dir().join("crust-fdsnws.sock").exists());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let spans_first = rt.block_on(async {
            let mut cfg = FdsnwsConfig::default();
            cfg.index.database_url = format!("sqlite://{}", db_path.display());
            let driver = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(root.path()))
                .await
                .unwrap();
            driver
                .query_spans(&crate::index::SpanQuery::default())
                .await
                .unwrap()
        });
        assert_eq!(spans_first.len(), 1);
        assert_eq!(spans_first[0].network, "IU");
        assert_eq!(spans_first[0].station, "ANMO");

        let second = run_index_sync(Some(root.path()), &[]).unwrap();
        assert_eq!(second.files_seen, 1);
        assert_eq!(second.files_skipped_unchanged, 1);
        assert_eq!(second.files_appended, 0);
        assert_eq!(second.files_reindexed, 0);
        assert_eq!(second.files_deleted, 0);

        let spans_second = rt.block_on(async {
            let mut cfg = FdsnwsConfig::default();
            cfg.index.database_url = format!("sqlite://{}", db_path.display());
            let driver = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(root.path()))
                .await
                .unwrap();
            driver
                .query_spans(&crate::index::SpanQuery::default())
                .await
                .unwrap()
        });
        assert_eq!(spans_first, spans_second);
    }

    #[test]
    fn run_index_sync_honors_set_override_and_allows_absent_default_archive() {
        let (_dir, root) = make_test_root();
        let archive_dir = root.path().join("var/data/archive");
        assert!(!archive_dir.exists());

        let custom_db = root.path().join("custom/availability.db");
        let overrides = vec![format!(
            "index.database_url=sqlite://{}",
            custom_db.display()
        )];

        let report = run_index_sync(Some(root.path()), &overrides).unwrap();
        assert_eq!(report, ScanReport::default());
        assert!(custom_db.is_file());
    }

    #[test]
    fn run_index_sync_rejects_unreadable_targets_and_invalid_config() {
        // 1. Regular file at default archive path
        let (_dir1, root1) = make_test_root();
        let archive_file = root1.path().join("var/data/archive");
        fs::create_dir_all(archive_file.parent().unwrap()).unwrap();
        fs::write(&archive_file, b"not a directory").unwrap();
        assert!(run_index_sync(Some(root1.path()), &[]).is_err());

        // 2. Broken symlink at default archive path
        #[cfg(unix)]
        {
            let (_dir2, root2) = make_test_root();
            let archive_link = root2.path().join("var/data/archive");
            fs::create_dir_all(archive_link.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(root2.path().join("does-not-exist"), &archive_link).unwrap();
            assert!(run_index_sync(Some(root2.path()), &[]).is_err());
        }

        // 3. Explicit non-default archive pointing to missing directory
        let (_dir3, root3) = make_test_root();
        fs::write(
            root3.etc_plugins_dir().join("crust-fdsnws.toml"),
            "[[archives]]\nname = \"custom\"\nlayout = \"sds\"\npath = \"var/data/missing-archive\"\n",
        )
        .unwrap();
        assert!(run_index_sync(Some(root3.path()), &[]).is_err());

        // 4. Invalid --set syntax, invalid config validation, and invalid database_url
        assert!(run_index_sync(Some(root1.path()), &["not-a-kv".to_string()]).is_err());
        let (_dir4, root4) = make_test_root();
        assert!(
            run_index_sync(Some(root4.path()), &["index.subindex_secs=0".to_string()]).is_err()
        );
        assert!(
            run_index_sync(
                Some(root4.path()),
                &["index.database_url=unsupported://bad".to_string()]
            )
            .is_err()
        );
    }

    const SAMPLE_STATIONXML_WITH_RESPONSE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>TestNet</Source>
  <Created>2024-06-01T00:00:00Z</Created>
  <Network code="IU" startDate="1988-01-01T00:00:00Z">
    <Station code="ANMO" startDate="1990-01-01T00:00:00Z">
      <Latitude>34.94591</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1820.0</Elevation>
      <Site><Name>Albuquerque, NM, USA</Name></Site>
      <Channel code="BHZ" locationCode="00" startDate="2010-01-01T00:00:00Z">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>100.0</Depth>
        <SampleRate>20.0</SampleRate>
        <Response>
          <InstrumentSensitivity>
            <Value>3.27e9</Value>
            <Frequency>0.02</Frequency>
            <InputUnits><Name>M/S</Name></InputUnits>
            <OutputUnits><Name>COUNTS</Name></OutputUnits>
          </InstrumentSensitivity>
        </Response>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>"#;

    #[test]
    fn run_station_sync_builds_cache_and_load_or_build_reuses_without_reparse() {
        let (_dir, root) = make_test_root();
        let inv_dir = root.path().join("etc/inventory");
        fs::write(inv_dir.join("iu_anmo.xml"), SAMPLE_STATIONXML_WITH_RESPONSE).unwrap();

        let stats1 = run_station_sync(Some(root.path()), &[]).unwrap();
        assert_eq!(
            stats1,
            StationSyncStats {
                networks: 1,
                stations: 1,
                channels: 1,
                unique_responses: 1,
            }
        );
        let cache_path = root
            .path()
            .join("var/cache/crust-fdsnws/station-cache.rkyv");
        assert!(cache_path.is_file());
        assert!(!root.var_run_dir().join("crust-fdsnws.sock").exists());

        let etag1 = StationCache::load_from_file(&cache_path)
            .unwrap()
            .content_etag;

        let stats2 = run_station_sync(Some(root.path()), &[]).unwrap();
        assert_eq!(stats2, stats1);
        let snap2 = StationCache::load_from_file(&cache_path).unwrap();
        assert_eq!(snap2.content_etag, etag1);

        let loaded = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
        assert_eq!(loaded.snapshot().built_at_ns, snap2.built_at_ns);
    }

    #[test]
    fn run_station_sync_honors_set_overrides_and_rejects_invalid_targets() {
        let (_dir, root) = make_test_root();
        let custom_inv = root.path().join("custom-inv");
        fs::create_dir_all(&custom_inv).unwrap();
        fs::write(custom_inv.join("net.xml"), SAMPLE_STATIONXML_WITH_RESPONSE).unwrap();
        let custom_cache = root.path().join("custom-cache/station.rkyv");

        let overrides = vec![
            format!("inventory.inventory_dir={}", custom_inv.display()),
            format!("inventory.cache_path={}", custom_cache.display()),
        ];
        let stats = run_station_sync(Some(root.path()), &overrides).unwrap();
        assert_eq!(stats.channels, 1);
        assert!(custom_cache.is_file());

        // Missing inventory_dir fails
        let missing_inv = root.path().join("no-such-inventory");
        assert!(
            run_station_sync(
                Some(root.path()),
                &[format!("inventory.inventory_dir={}", missing_inv.display())]
            )
            .is_err()
        );

        // Regular file as inventory_dir fails
        let file_inv = root.path().join("inv-file.xml");
        fs::write(&file_inv, b"not a dir").unwrap();
        assert!(
            run_station_sync(
                Some(root.path()),
                &[format!("inventory.inventory_dir={}", file_inv.display())]
            )
            .is_err()
        );

        // Unwritable cache_path (parent is a regular file) fails
        let blocking_file = root.path().join("blocking-parent");
        fs::write(&blocking_file, b"file").unwrap();
        let bad_cache = blocking_file.join("station-cache.rkyv");
        assert!(
            run_station_sync(
                Some(root.path()),
                &[format!("inventory.cache_path={}", bad_cache.display())]
            )
            .is_err()
        );

        // Invalid --set override and invalid config validation fail
        assert!(run_station_sync(Some(root.path()), &["bad-override".to_string()]).is_err());
        assert!(run_station_sync(Some(root.path()), &["http.enabled=false".to_string()]).is_err());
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

    #[test]
    fn station_semaphore_initializes_and_reloads_only_when_limit_changes() {
        let state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
        let snap1 = state.snapshot();
        assert_eq!(snap1.station_semaphore.available_permits(), 8);
        assert!(format!("{snap1:?}").contains("station_semaphore_permits: 8"));

        // Unchanged max_concurrent_station keeps the existing Semaphore Arc.
        let mut same_cfg = snap1.config.clone();
        same_cfg.limits.retry_after_secs = 9;
        state.update_config(same_cfg).unwrap();
        let snap2 = state.snapshot();
        assert!(Arc::ptr_eq(
            &snap1.station_semaphore,
            &snap2.station_semaphore
        ));

        // Changed max_concurrent_station replaces the Semaphore with the new capacity.
        let mut changed_cfg = snap2.config.clone();
        changed_cfg.limits.max_concurrent_station = 3;
        state.update_config(changed_cfg).unwrap();
        let snap3 = state.snapshot();
        assert!(!Arc::ptr_eq(
            &snap2.station_semaphore,
            &snap3.station_semaphore
        ));
        assert_eq!(snap3.station_semaphore.available_permits(), 3);
    }
}
