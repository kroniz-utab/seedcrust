#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::process::ExitCode;

use crustarc::cli::{CliMode, parse_args, usage_text};
use crustarc::daemon::run_daemon;
use crustarc::stream::run_standalone;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("crustarc error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), crustarc::error::CrustArcError> {
    match parse_args(std::env::args())? {
        CliMode::PrintVersion => {
            println!("crustarc version: {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        CliMode::PrintHelp => {
            eprintln!("{}", usage_text());
            Ok(())
        }
        CliMode::Daemon {
            root,
            set_overrides,
        } => run_daemon(root, set_overrides),
        CliMode::Standalone(cfg) => {
            crustarc::logging::init_cli_tracing(cfg.verbose);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(run_standalone(*cfg))?;
            Ok(())
        }
    }
}
