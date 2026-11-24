#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::process::ExitCode;

use clap::Parser;
use crust_config::{CliOverride, CrustRoot, ResolveRequest, resolve_config};
use crust_plugin_sdk::{PluginContext, PluginHooks, PluginRuntime, log_structured};
use tokio::sync::mpsc;

use seedcrust::SeedcrustService;
use seedcrust::config::SeedcrustConfig;
use seedcrust::scope::ScopeState;

const DEFAULT_PLUGIN_NAME: &str = "seedcrust";

#[derive(Debug, Parser)]
#[command(
    name = "seedcrust",
    version,
    about = "SeedCrust SeedLink v3.1/v4.0 Plugin"
)]
struct Cli {
    /// Override $CRUSTCOMP_ROOT directory
    #[arg(long)]
    root: Option<std::path::PathBuf>,

    /// Override resolved config keys (--set key=value)
    #[arg(long = "set", value_name = "KEY=VALUE")]
    overrides: Vec<String>,
}

enum ControlEvent {
    Reload {
        cfg: Box<SeedcrustConfig>,
    },
    AssignStations {
        generation: u64,
        stations: Vec<String>,
    },
    UnassignStations {
        generation: u64,
        stations: Vec<String>,
    },
    ScopeFilter {
        rules: Vec<String>,
    },
    Shutdown,
}

struct SeedcrustHooks {
    plugin_name: String,
    tx: mpsc::UnboundedSender<ControlEvent>,
    scope: ScopeState,
}

impl PluginHooks for SeedcrustHooks {
    fn on_reload(&mut self, ctx: &PluginContext) -> Result<(), String> {
        let cfg: SeedcrustConfig = ctx.config().deserialize().map_err(|e| e.to_string())?;
        self.scope.reload_from_context(ctx);
        let _ = self.tx.send(ControlEvent::Reload { cfg: Box::new(cfg) });
        log_structured(
            "INFO",
            ctx.plugin_name(),
            "reloaded seedcrust configuration and inventory mapping",
        );
        Ok(())
    }

    fn on_assign_stations(&mut self, generation: u64, stations: &[String]) -> Result<(), String> {
        self.scope.assign_stations(generation, stations);
        let _ = self.tx.send(ControlEvent::AssignStations {
            generation,
            stations: stations.to_vec(),
        });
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
        self.scope.unassign_stations(generation, stations);
        let _ = self.tx.send(ControlEvent::UnassignStations {
            generation,
            stations: stations.to_vec(),
        });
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
        self.scope.set_scope_rules(rules)?;
        let _ = self.tx.send(ControlEvent::ScopeFilter {
            rules: rules.to_vec(),
        });
        log_structured(
            "INFO",
            &self.plugin_name,
            &format!("updated scope filter with {} rule(s)", rules.len()),
        );
        Ok(())
    }

    fn on_shutdown(&mut self) {
        let _ = self.tx.send(ControlEvent::Shutdown);
        log_structured("INFO", &self.plugin_name, "shutting down cleanly");
    }
}

fn resolve_plugin_name() -> String {
    match std::env::var("CRUSTCOMP_PLUGIN_NAME") {
        Ok(val) if !val.is_empty() => val,
        _ => DEFAULT_PLUGIN_NAME.to_string(),
    }
}

fn run() -> Result<(), String> {
    let cli = Cli::parse();
    let plugin_name = resolve_plugin_name();

    let root = CrustRoot::resolve(cli.root.as_deref()).map_err(|e| e.to_string())?;
    let ctx =
        PluginContext::load_with_root(root.clone(), &plugin_name).map_err(|e| e.to_string())?;

    let mut cfg: SeedcrustConfig = ctx.config().deserialize().map_err(|e| e.to_string())?;
    if !cli.overrides.is_empty() {
        let parsed: Vec<CliOverride> = cli
            .overrides
            .iter()
            .map(|s| CliOverride::parse(s).map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        let req = ResolveRequest::new(&plugin_name).with_overrides(parsed);
        let resolved = resolve_config(&root, &req).map_err(|e| e.to_string())?;
        cfg = resolved.deserialize().map_err(|e| e.to_string())?;
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    let service = rt.block_on(SeedcrustService::start(cfg, &root, Some(&ctx)))?;
    log_structured(
        "INFO",
        ctx.plugin_name(),
        &format!(
            "seedcrust listening on tcp://{}{}",
            service.tcp_addr,
            service
                .tls_addr
                .map(|a| format!(", tls://{a}"))
                .unwrap_or_default()
        ),
    );

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<ControlEvent>();
    let hooks = SeedcrustHooks {
        plugin_name: plugin_name.clone(),
        tx: ev_tx,
        scope: service.scope.clone(),
    };

    let mut runtime = PluginRuntime::with_hooks(ctx, Box::new(hooks)).map_err(|e| e.to_string())?;
    let runtime_thread = std::thread::Builder::new()
        .name("seedcrust-control".to_string())
        .spawn(move || {
            if let Err(err) = runtime.run() {
                log_structured(
                    "ERROR",
                    &plugin_name,
                    &format!("plugin control runtime exited with error: {err}"),
                );
            }
        })
        .map_err(|e| format!("failed to spawn control thread: {e}"))?;

    rt.block_on(async {
        while let Some(ev) = ev_rx.recv().await {
            match ev {
                ControlEvent::Reload { cfg } => {
                    if let Err(err) = service.reload(&cfg, None).await {
                        log_structured("WARN", "seedcrust", &format!("reload failed: {err}"));
                    }
                }
                ControlEvent::AssignStations {
                    generation,
                    stations,
                } => {
                    service.scope.assign_stations(generation, &stations);
                }
                ControlEvent::UnassignStations {
                    generation,
                    stations,
                } => {
                    service.scope.unassign_stations(generation, &stations);
                }
                ControlEvent::ScopeFilter { rules } => {
                    let _ = service.scope.set_scope_rules(&rules);
                }
                ControlEvent::Shutdown => break,
            }
        }
        service.shutdown().await;
    });

    let _ = runtime_thread.join();
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
