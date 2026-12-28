#![allow(clippy::unwrap_used, clippy::expect_used)]

//! The wait for a local `seedcrust` must not hold back a reload or a stop.

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use crust_config::CrustRoot;
use crust_plugin_sdk::PluginContext;
use crustarc::config::ArchiverRunConfig;
use crustarc::local_seedcrust::waiting_reason;
use crustarc::stream::{DaemonControlEvent, run_archiver};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

const SOON: Duration = Duration::from_secs(3);

/// A root with `seedcrust` installed and enabled, not running, and a `crustarc` config.
fn config(root: &CrustRoot, crustarc_toml: &str) -> ArchiverRunConfig {
    fs::write(root.etc_dir().join("plugins/crustarc.toml"), crustarc_toml).expect("config");
    let ctx = PluginContext::load_with_root(root.clone(), "crustarc").expect("context");
    ArchiverRunConfig::from_plugin_context(&ctx).expect("run config")
}

fn paired_root() -> (TempDir, CrustRoot) {
    let dir = tempfile::Builder::new()
        .prefix("sc-wait-")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("root");
    crust_config::init_root(&root).expect("init");
    fs::create_dir_all(root.plugins_dir().join("seedcrust")).expect("plugin dir");
    fs::write(
        root.plugins_dir().join("seedcrust/plugin.toml"),
        "name = \"seedcrust\"\n",
    )
    .expect("manifest");
    fs::write(
        root.etc_dir().join("enabled.toml"),
        "plugins = [\"seedcrust\"]\n",
    )
    .expect("enabled");
    fs::create_dir_all(root.etc_dir().join("plugins")).expect("config dir");
    (dir, root)
}

/// Nothing listens on port 1 and no ring has this name.
const DOWN: &str = "seedlink_url = \"slink://127.0.0.1:1\"\nshm_path = \"/nonexistent/ring.shm\"\n";

async fn wait_until_waiting() {
    tokio::time::timeout(SOON, async {
        while waiting_reason().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("degraded while waiting");
}

#[tokio::test]
async fn a_reload_with_a_corrected_endpoint_ends_the_wait() {
    let (_dir, root) = paired_root();
    let server = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = server.local_addr().expect("addr").port();
    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_archiver(
        config(&root, DOWN),
        Some(rx),
        Arc::clone(&shutdown),
    ));
    wait_until_waiting().await;

    let fixed = config(&root, &format!("source = \"slink://127.0.0.1:{port}\"\n"));
    tx.send(DaemonControlEvent::Reload(Box::new(fixed)))
        .expect("reload");
    tokio::time::timeout(SOON, server.accept())
        .await
        .expect("connects to the corrected server")
        .expect("accept");

    shutdown.notify_one();
    tokio::time::timeout(SOON, task)
        .await
        .expect("stops while connecting")
        .expect("join")
        .expect("clean stop");
}

#[tokio::test]
async fn a_stop_ends_the_wait() {
    let (_dir, root) = paired_root();
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_archiver(
        config(&root, DOWN),
        None,
        Arc::clone(&shutdown),
    ));
    wait_until_waiting().await;
    shutdown.notify_one();
    tokio::time::timeout(SOON, task)
        .await
        .expect("stops while waiting")
        .expect("join")
        .expect("clean stop");
}
