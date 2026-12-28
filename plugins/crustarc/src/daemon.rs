use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crust_config::{CliOverride, CrustRoot, ResolveRequest, resolve_config};
use crust_plugin_sdk::{
    PluginContext, PluginHooks, PluginRuntime, PluginShutdownHandle, ScopeFilter, log_structured,
};
use tokio::sync::{Notify, mpsc};

use crate::config::ArchiverRunConfig;
use crate::error::CrustArcError;
use crate::local_seedcrust::waiting_reason;
use crate::logging::{extract_logging_level, init_daemon_tracing};
use crate::stream::{DaemonControlEvent, run_archiver_with_stop};

struct CrustArcHooks {
    tx: mpsc::UnboundedSender<DaemonControlEvent>,
    shutdown: Arc<Notify>,
    stop: Arc<AtomicBool>,
}

impl PluginHooks for CrustArcHooks {
    fn on_reload(&mut self, ctx: &PluginContext) -> Result<(), String> {
        let cfg = ArchiverRunConfig::from_plugin_context(ctx).map_err(|e| e.to_string())?;
        self.tx
            .send(DaemonControlEvent::Reload(Box::new(cfg)))
            .map_err(|_| "archiver loop stopped".to_string())
    }

    fn on_assign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        self.tx
            .send(DaemonControlEvent::AssignStations {
                generation,
                stations: stations.to_vec(),
            })
            .map_err(|_| "archiver loop stopped".to_string())
    }

    fn on_unassign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        self.tx
            .send(DaemonControlEvent::UnassignStations {
                generation,
                stations: stations.to_vec(),
            })
            .map_err(|_| "archiver loop stopped".to_string())
    }

    fn on_scope_filter(&mut self, rules: &[String]) -> Result<(), String> {
        let _ = ScopeFilter::parse_rules(rules)?;
        self.tx
            .send(DaemonControlEvent::SetScope(rules.to_vec()))
            .map_err(|_| "archiver loop stopped".to_string())
    }

    fn degraded(&self) -> Option<String> {
        waiting_reason()
    }

    fn on_shutdown(&mut self) {
        // Flag first: the archiver may handle `Shutdown` at once, and its sync budget (#147)
        // only applies once the stop flag is set.
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.tx.send(DaemonControlEvent::Shutdown);
        // `notify_one` keeps a permit when no one is waiting yet (e.g. while the initial connect
        // retries), unlike `notify_waiters` which drops the signal. Exactly one task waits here.
        self.shutdown.notify_one();
    }
}

/// Runs the control runtime, then stops the archiver, whatever ended it.
fn run_control_thread(
    run: impl FnOnce() -> Result<(), CrustArcError>,
    tx: &mpsc::UnboundedSender<DaemonControlEvent>,
    stop: &AtomicBool,
    shutdown: &Notify,
) -> Result<(), CrustArcError> {
    let res = run();
    stop.store(true, Ordering::SeqCst);
    let _ = tx.send(DaemonControlEvent::Shutdown);
    shutdown.notify_one();
    res
}

struct ShutdownOnDrop {
    handle: PluginShutdownHandle,
}

impl Drop for ShutdownOnDrop {
    fn drop(&mut self) {
        self.handle.request_shutdown();
    }
}

/// Run `crustarc` in CrustComP Daemon mode:
/// - `PluginRuntime` services `var/run/crustarc.sock` on a dedicated OS thread.
/// - Tokio multi-thread runtime drives `RecordStream` ingestion and archive persistence.
pub fn run_daemon(
    root_override: Option<PathBuf>,
    set_overrides: Vec<CliOverride>,
) -> Result<(), CrustArcError> {
    let root = CrustRoot::resolve(root_override.as_deref())
        .map_err(crust_plugin_sdk::PluginSdkError::Config)?;
    let ctx = PluginContext::load_with_root(root.clone(), "crustarc")?;
    let (initial_cfg, log_level) = if set_overrides.is_empty() {
        (
            ArchiverRunConfig::from_plugin_context(&ctx)?,
            extract_logging_level(ctx.config()),
        )
    } else {
        let resolved = resolve_config(
            &root,
            &ResolveRequest::new("crustarc").with_overrides(set_overrides),
        )
        .map_err(crust_plugin_sdk::PluginSdkError::Config)?;
        (
            ArchiverRunConfig::from_resolved_config(&root, &resolved, &ctx)?,
            extract_logging_level(&resolved),
        )
    };
    init_daemon_tracing(log_level.as_deref());

    let tokio_rt = crate::stream::build_runtime()?;

    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    // Tells a checkpoint already in progress to finish on the sync pool; set before `notify_one`.
    let stop = Arc::new(AtomicBool::new(false));
    let hooks = CrustArcHooks {
        tx: tx.clone(),
        shutdown: Arc::clone(&shutdown),
        stop: Arc::clone(&stop),
    };

    let mut runtime = PluginRuntime::with_hooks(ctx, Box::new(hooks))?;
    runtime.bind()?;
    let shutdown_handle = runtime.shutdown_handle();

    let rt_shutdown = Arc::clone(&shutdown);
    let rt_stop = Arc::clone(&stop);
    let control_handle = thread::Builder::new()
        .name("crustarc-control".to_string())
        .spawn(move || {
            run_control_thread(
                || runtime.run().map_err(CrustArcError::from),
                &tx,
                &rt_stop,
                &rt_shutdown,
            )
        })?;
    let _control_shutdown_guard = ShutdownOnDrop {
        handle: shutdown_handle.clone(),
    };

    log_structured("INFO", "crustarc", "starting Tokio archiver runtime");
    let archiver_res = tokio_rt.block_on(run_archiver_with_stop(
        initial_cfg,
        Some(rx),
        shutdown,
        stop,
    ));
    shutdown_handle.request_shutdown();

    let control_res = control_handle
        .join()
        .map_err(|_| CrustArcError::Config("control runtime thread panicked".into()))
        .and_then(|res| res);
    match (archiver_res, control_res) {
        (Err(arch_err), Ok(())) => Err(arch_err),
        (Err(arch_err), Err(ctrl_err)) => {
            log_structured(
                "WARN",
                "crustarc",
                &format!("control runtime exited with error during shutdown: {ctrl_err}"),
            );
            Err(arch_err)
        }
        (Ok(_), Err(ctrl_err)) => Err(ctrl_err),
        (Ok(_), Ok(())) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hooks() -> (
        CrustArcHooks,
        mpsc::UnboundedReceiver<DaemonControlEvent>,
        Arc<Notify>,
        Arc<AtomicBool>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let h = CrustArcHooks {
            tx,
            shutdown: Arc::clone(&shutdown),
            stop: Arc::clone(&stop),
        };
        (h, rx, shutdown, stop)
    }

    /// A rejected reload must send nothing, so the archiver keeps its running config.
    #[test]
    fn on_reload_with_one_day_of_retention_is_rejected_and_sends_nothing() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        crust_config::init_root(&root).unwrap();
        std::fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
        std::fs::write(
            root.plugin_defaults_path("crustarc"),
            include_str!("../defaults.toml"),
        )
        .unwrap();
        std::fs::write(
            root.plugin_override_path("crustarc"),
            "retention_days = 1\n",
        )
        .unwrap();
        let ctx = PluginContext::load_with_root(root, "crustarc").unwrap();

        let (mut h, mut rx, _, _) = hooks();
        assert!(h.on_reload(&ctx).unwrap_err().contains("retention_days"));
        assert!(rx.try_recv().is_err());
    }

    /// A supervisor stop reaches the archiver only through this hook; without the flag a
    /// checkpoint already running keeps syncing one file at a time (#126).
    #[tokio::test]
    async fn on_shutdown_sets_the_stop_flag_and_wakes_the_archiver() {
        let (mut h, mut rx, shutdown, stop) = hooks();
        assert!(!stop.load(Ordering::SeqCst));
        h.on_shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(5), shutdown.notified())
            .await
            .expect("archiver not woken");
        assert!(stop.load(Ordering::SeqCst));
        assert!(matches!(rx.try_recv(), Ok(DaemonControlEvent::Shutdown)));
    }

    /// The control runtime ending for any reason (even an error) must stop the archiver too.
    #[tokio::test]
    async fn control_thread_exit_sets_the_stop_flag_and_wakes_the_archiver() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let shutdown = Notify::new();
        let stop = AtomicBool::new(false);
        let res = run_control_thread(
            || Err(CrustArcError::Config("boom".into())),
            &tx,
            &stop,
            &shutdown,
        );
        assert!(res.is_err(), "the control error is passed on");
        tokio::time::timeout(std::time::Duration::from_secs(5), shutdown.notified())
            .await
            .expect("archiver not woken");
        assert!(stop.load(Ordering::SeqCst));
        assert!(matches!(rx.try_recv(), Ok(DaemonControlEvent::Shutdown)));
    }
}
