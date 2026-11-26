#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use crust_fdsnws::runtime::{run_event_import, run_fdsnws};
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
}

#[derive(Debug, Subcommand)]
enum EventCommand {
    /// Import QuakeML 1.2 XML file or directory into configured [events].database_url
    Import {
        /// Path to a QuakeML 1.2 XML file or directory of .xml files
        path: PathBuf,
    },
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
