#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use crust_fdsnws::runtime::run_fdsnws;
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
    #[arg(long)]
    root: Option<PathBuf>,

    /// Override resolved config keys (--set key=value)
    #[arg(long = "set", value_name = "KEY=VALUE")]
    overrides: Vec<String>,
}

fn main() -> ExitCode {
    install_rustls_ring_provider();
    let cli = Cli::parse();
    match run_fdsnws(cli.root.as_deref(), &cli.overrides) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            log_structured("ERROR", "crust-fdsnws", &format!("fatal error: {err}"));
            eprintln!("crust-fdsnws error: {err}");
            ExitCode::FAILURE
        }
    }
}
