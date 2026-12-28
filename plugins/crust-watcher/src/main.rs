#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use crust_plugin_sdk::log_structured;
use crust_watcher::runtime::run_watcher;

fn main() {
    if std::env::args()
        .skip(1)
        .any(|a| a == "--version" || a == "-V")
    {
        println!("crust-watcher {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    if let Err(err) = run_watcher() {
        log_structured("ERROR", "crust-watcher", &format!("fatal error: {err}"));
        std::process::exit(1);
    }
}
