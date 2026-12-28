#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Reload and stop while `crustarc` waits for its source, initially or on a reconnect.

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use crust_config::CrustRoot;
use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::PluginContext;
use crust_recordstream::WaveformEnvelope;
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

#[tokio::test]
async fn a_reload_during_a_reconnect_keeps_each_checkpoint_in_its_own_state_file() {
    let dir = TempDir::new().expect("tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("root");
    crust_config::init_root(&root).expect("init");
    fs::create_dir_all(root.etc_dir().join("plugins")).expect("config dir");
    let ring = dir.path().join("a.shm");
    let mut writer = ShmRingWriter::create(&ring, 8, 2048).expect("ring");
    let toml = |source: &str, state: &str| {
        format!(
            "source = \"{source}\"\nseedlink_url = \"slink://127.0.0.1:1\"\nstate_file = \"{}\"\n\
             idle_flush_secs = 1\nretention_days = 0\n",
            dir.path().join(state).display()
        )
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_archiver(
        config(
            &root,
            &toml(&format!("shm://{}", ring.display()), "a.state"),
        ),
        Some(rx),
        Arc::clone(&shutdown),
    ));

    let sid = SourceId::from_nslc("XX", "STA", "00", "BHZ").expect("sid");
    let start = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, 0, 0).expect("time");
    let mut opts = PackOptions::new(sid, start, 100.0);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let (mut records, _) = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3, 4])).expect("pack");
    let frame = WaveformEnvelope::from_mseed_record(7, records.remove(0))
        .expect("envelope")
        .to_ipc_frame()
        .expect("frame");
    writer.write_frame(&frame).expect("publish");
    let old = dir.path().join("a.state");
    tokio::time::timeout(SOON, async {
        while !old.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("checkpoint of the first source");
    let saved = fs::read_to_string(&old).expect("state");

    // Two reloads to sources that are down: the first starts the reconnect, the second arrives
    // while it waits.
    for (port, state) in [(1, "b.state"), (2, "c.state")] {
        let next = config(&root, &toml(&format!("slink://127.0.0.1:{port}"), state));
        tx.send(DaemonControlEvent::Reload(Box::new(next)))
            .expect("reload");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    shutdown.notify_one();
    tokio::time::timeout(SOON, task)
        .await
        .expect("stops")
        .expect("join")
        .expect("clean stop");

    assert!(!dir.path().join("b.state").exists());
    assert!(!dir.path().join("c.state").exists());
    let after = fs::read_to_string(&old).expect("state");
    assert_eq!(after, saved);
    assert!(after.contains("XX_STA"), "{after}");
}
