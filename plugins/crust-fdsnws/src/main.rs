#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use crust_fdsnws::runtime::{run_event_import, run_fdsnws, run_index_sync, run_station_sync};
use crust_fdsnws::server::install_rustls_ring_provider;
use crust_plugin_sdk::log_structured;

#[derive(Debug, Parser)]
#[command(
    name = "crust-fdsnws",
    version,
    about = "SeedCrust FDSN Web Services v1.x CrustComP Plugin"
)]
struct Cli {
    /// Override $CRUSTCOMP_ROOT directory
    #[arg(long, global = true)]
    root: Option<PathBuf>,

    /// Override resolved config keys (--set key=value)
    #[arg(long = "set", value_name = "KEY=VALUE", global = true)]
    overrides: Vec<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Manage seismic event catalog data
    Event {
        #[command(subcommand)]
        action: EventCommand,
    },
    /// Manage the waveform availability index
    Index {
        #[command(subcommand)]
        action: IndexCommand,
    },
    /// Manage the station metadata cache
    Station {
        #[command(subcommand)]
        action: StationCommand,
    },
}

#[derive(Debug, Subcommand)]
enum EventCommand {
    /// Import QuakeML 1.2 XML file or directory into configured [events].database_url
    Import {
        /// Path to a QuakeML 1.2 XML file or directory of .xml files
        path: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum IndexCommand {
    /// Reconcile configured [[archives]] into [index].database_url and checkpoint
    Sync,
}

#[derive(Debug, Subcommand)]
enum StationCommand {
    /// Pre-build and atomically persist StationCache from [inventory].inventory_dir
    Sync,
}

fn main() -> ExitCode {
    install_rustls_ring_provider();
    let cli = Cli::parse();
    let res = match cli.command {
        Some(Command::Event {
            action: EventCommand::Import { path },
        }) => match run_event_import(cli.root.as_deref(), &cli.overrides, &path) {
            Ok(stats) => {
                println!(
                    "imported {} event(s) from {} file(s) (scanned {}, failed {})",
                    stats.events_upserted,
                    stats.files_imported,
                    stats.files_scanned,
                    stats.files_failed
                );
                Ok(())
            }
            Err(err) => Err(err),
        },
        Some(Command::Index {
            action: IndexCommand::Sync,
        }) => run_index_sync(cli.root.as_deref(), &cli.overrides).map(|report| {
            println!(
                "synced availability index: seen {} file(s), unchanged {}, appended {}, reindexed {}, deleted {}",
                report.files_seen,
                report.files_skipped_unchanged,
                report.files_appended,
                report.files_reindexed,
                report.files_deleted
            );
        }),
        Some(Command::Station {
            action: StationCommand::Sync,
        }) => run_station_sync(cli.root.as_deref(), &cli.overrides).map(|stats| {
            println!(
                "synced StationCache: {} network(s), {} station(s), {} channel(s), {} unique response(s)",
                stats.networks, stats.stations, stats.channels, stats.unique_responses
            );
        }),
        None => run_fdsnws(cli.root.as_deref(), &cli.overrides),
    };
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            log_structured("ERROR", "crust-fdsnws", &format!("fatal error: {err}"));
            eprintln!("crust-fdsnws error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_index_sync_and_station_sync_with_global_flags() {
        let index_cli = Cli::try_parse_from([
            "crust-fdsnws",
            "--root",
            "/tmp/r",
            "index",
            "sync",
            "--set",
            "index.subindex_secs=60",
        ])
        .expect("parse index sync");
        assert_eq!(index_cli.root, Some(PathBuf::from("/tmp/r")));
        assert_eq!(index_cli.overrides, vec!["index.subindex_secs=60"]);
        assert!(matches!(
            index_cli.command,
            Some(Command::Index {
                action: IndexCommand::Sync
            })
        ));

        let station_cli = Cli::try_parse_from([
            "crust-fdsnws",
            "station",
            "sync",
            "--root",
            "/tmp/r",
            "--set",
            "inventory.cache_path=/tmp/c",
        ])
        .expect("parse station sync");
        assert_eq!(station_cli.root, Some(PathBuf::from("/tmp/r")));
        assert_eq!(station_cli.overrides, vec!["inventory.cache_path=/tmp/c"]);
        assert!(matches!(
            station_cli.command,
            Some(Command::Station {
                action: StationCommand::Sync
            })
        ));

        assert!(Cli::try_parse_from(["crust-fdsnws", "sync"]).is_err());
    }
}
