#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use crust_config::CrustRoot;
use crust_marketplace::{MarketplaceCatalog, PluginManifest};
use crust_mseed::NsTime;
use crust_recordstream::{
    ProtocolPreference, RecordStream, RecordStreamConfig, SeedLinkEndpoint, StreamEndpoint,
    TlsClientOptions,
};
use crust_slink_proto::{AuthCredentials, StreamConfig};
use crust_watcher::config::{PollingConfig, TargetConfig, WatcherConfig};
use crust_watcher::http::{SharedStore, build_router};
use crust_watcher::ingest::run_target_loop;
use crust_watcher::state::{InventoryLookup, WatcherStore};
use seedcrust::SeedcrustService;
use seedcrust::config::SeedcrustConfig;
use seedcrust::ringbuffer::RingBuffer;
use seedcrust::shm::{IngestPipeline, ShmEgress};
use seedcrust_e2e::{
    ACQUISITION_PLUGINS as PLUGINS, ALL_PLUGINS, SupervisorGuard, alloc_free_port,
    build_temp_marketplace, collect_files_recursive, ensure_test_prerequisites, find_crustcomp_bin,
    http_get, init_supervisor_node, make_ms2, make_ms2_at, make_ms3, read_proc_vmrss_kib,
    run_crustcomp, sha256_password_hash, shm_dir, short_temp_dir, stationxml_payload, status_json,
    wait_plugins_healthy, wait_until, wait_until_with_logs, workspace_root, write_fifo_record,
};
use serde_json::Value;
use tempfile::TempDir;

#[test]
fn marketplace_toml_validates_with_crust_marketplace() {
    let ws = workspace_root().expect("workspace root");
    let mkt_path = ws.join("marketplace.toml");
    let raw = fs::read_to_string(&mkt_path).expect("read marketplace.toml");
    let catalog = MarketplaceCatalog::from_toml_str(&mkt_path, &raw).expect("parse marketplace");

    assert_eq!(catalog.marketplace.name, "seedcrust");
    let acq = catalog
        .bundles
        .get("acquisition")
        .expect("acquisition bundle");
    assert_eq!(
        acq,
        &vec![
            "seedcrust".to_string(),
            "crustarc".to_string(),
            "crust-watcher".to_string()
        ]
    );
    let ws_bundle = catalog
        .bundles
        .get("webservices")
        .expect("webservices bundle");
    assert_eq!(ws_bundle, &vec!["crust-fdsnws".to_string()]);
    let full = catalog.bundles.get("full").expect("full bundle");
    assert_eq!(
        full,
        &vec![
            "seedcrust".to_string(),
            "crustarc".to_string(),
            "crust-watcher".to_string(),
            "crust-fdsnws".to_string()
        ]
    );
    assert_eq!(catalog.plugins.len(), 4);

    for name in ALL_PLUGINS {
        let entry = catalog
            .find_plugin(name)
            .unwrap_or_else(|| panic!("missing plugin {name} in marketplace.toml"));
        let manifest_path = ws.join("plugins").join(name).join("plugin.toml");
        let manifest_raw = fs::read_to_string(&manifest_path).expect("read plugin.toml");
        let manifest = PluginManifest::from_toml_str(&manifest_path, &manifest_raw)
            .expect("parse plugin.toml");
        assert_eq!(entry.version, manifest.version);
        assert_eq!(entry.crustcomp_api, manifest.crustcomp_api);
        assert_eq!(entry.ipc_proto, manifest.ipc_proto);
        assert_eq!(entry.os, manifest.os);
        assert_eq!(entry.arch, manifest.arch);
        assert_eq!(entry.dependencies, manifest.dependencies);
    }
}

#[test]
fn colocated_acquisition_node_supervisor_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-coloc-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    let standalone_root = tmp.path().join("solo");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &PLUGINS, false)
        .expect("build temp marketplace");

    // Verify standalone compatibility gate for each plugin individually without --force.
    for name in PLUGINS {
        let target = format!("{name}@seedcrust");
        init_supervisor_node(
            &crustcomp,
            &standalone_root.join(name),
            &mkt_dir,
            &[],
            &[&[target.as_str()]],
        )
        .expect("init solo node");
    }

    // Co-located acquisition node setup: init -> inventory sync -> bundle install.
    let inv_xml = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("stations.xml", &inv_xml)],
        &[&["--bundle", "acquisition@seedcrust"]],
    )
    .expect("init colocated node");

    let sl_port = alloc_free_port().expect("sl port");
    let http_port = alloc_free_port().expect("http port");
    let http_addr: SocketAddr = format!("127.0.0.1:{http_port}")
        .parse()
        .expect("socket addr");
    let fifo_path = root.join("var/run/ingest.fifo");
    let spool_dir = root.join("spool");
    fs::create_dir_all(&spool_dir).expect("create spool");
    let shm_path = shm_dir(&root).join("seedcrust-waveforms.shm");

    fs::write(
        root.join("etc/plugins/seedcrust.toml"),
        format!(
            r#"[server]
bind_addr = "127.0.0.1"
port = {sl_port}

[ringbuffer]
size_bytes = 262144
flush_interval_ms = 100

[shm]
enabled = true
slot_count = 256
slot_data_capacity = 4352

[[drivers.mseedfifo]]
name = "fifo_in"
enabled = true
fifo_path = "{}"
create_fifo = true
reopen_on_eof = true

[[drivers.mseedscan]]
name = "scan_in"
enabled = true
dirs = ["{}"]
scan_interval_ms = 50
"#,
            fifo_path.display(),
            spool_dir.display()
        ),
    )
    .expect("write seedcrust.toml");

    fs::write(
        root.join("etc/plugins/crustarc.toml"),
        format!(
            r#"source = "shm"
shm_path = "{}"
seedlink_url = "slink://127.0.0.1:{sl_port}"
state_file = "var/data/crustarc/crustarc.state"
state_format = "v2"
state_interval = 1
buffer_blocks = 0

[[archives]]
layout = "sds"
path = "var/data/archive"
"#,
            shm_path.display()
        ),
    )
    .expect("write crustarc.toml");

    fs::write(
        root.join("etc/plugins/crust-watcher.toml"),
        format!(
            r#"[http]
bind = "127.0.0.1:{http_port}"

[polling]
interval_secs = 1
persist_interval_secs = 1

[[targets]]
name = "local"
endpoint = "auto"
shm_path = "{}"
seedlink_url = "slink://127.0.0.1:{sl_port}"
stations = ["*"]
live_stream = true
group = "acq"
"#,
            shm_path.display()
        ),
    )
    .expect("write crust-watcher.toml");

    run_crustcomp(
        &crustcomp,
        &root,
        &["enable", "seedcrust", "crustarc", "crust-watcher"],
    )
    .expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    // Start seedcrust first so shm:// egress and TCP listener exist before consumers attach.
    run_crustcomp(&crustcomp, &root, &["start", "seedcrust"]).expect("start seedcrust");
    wait_plugins_healthy(&crustcomp, &root, &["seedcrust"], 2).expect("seedcrust healthy");
    run_crustcomp(&crustcomp, &root, &["start", "crustarc", "crust-watcher"])
        .expect("start consumers");

    wait_plugins_healthy(&crustcomp, &root, &PLUGINS, 2).expect("all healthy");

    // Inject miniSEED v2 via mseedfifo and miniSEED v3 via mseedscan.
    write_fifo_record(
        &fifo_path,
        &make_ms2("IU", "ANMO", "BHZ", 1, 10).expect("ms2"),
    )
    .expect("write fifo");
    fs::write(
        spool_dir.join("xx_test.mseed3"),
        make_ms3("FDSN:XX_TEST_00_B_H_Z", 2, 20).expect("ms3"),
    )
    .expect("write mseed3");

    // Verify crustarc wrote SDS archive files and #V2 State File via shm://.
    let archive_root = root.join("var/data/archive");
    let state_path = root.join("var/data/crustarc/crustarc.state");
    wait_until_with_logs(
        Duration::from_secs(10),
        "SDS archives and #V2 state file",
        &[&root],
        || {
            let mut files = Vec::new();
            collect_files_recursive(&archive_root, &mut files);
            let has_iu = files
                .iter()
                .any(|p| p.to_string_lossy().contains("IU.ANMO.00.BHZ.D"));
            let has_xx = files
                .iter()
                .any(|p| p.to_string_lossy().contains("XX.TEST.00.BHZ.D"));
            let state_ok = fs::read_to_string(&state_path).is_ok_and(|s| {
                s.starts_with("#V2 ") && s.contains("IU_ANMO") && s.contains("XX_TEST")
            });
            has_iu && has_xx && state_ok
        },
    )
    .expect("wait archives");

    // Verify crust-watcher HTTP JSON API & MmapInventory coordinate enrichment.
    wait_until(
        Duration::from_secs(10),
        "crust-watcher summary and inventory coordinates",
        || {
            let Ok((code, body)) = http_get(http_addr, "/api/v1/summary") else {
                return false;
            };
            if code != 200 {
                return false;
            }
            let sum: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            if sum["total_stations"].as_u64().unwrap_or(0) < 2 {
                return false;
            }
            let Ok((c1, b1)) = http_get(http_addr, "/api/v1/stations/IU_ANMO") else {
                return false;
            };
            let Ok((c2, b2)) = http_get(http_addr, "/api/v1/stations/XX_TEST") else {
                return false;
            };
            if c1 != 200 || c2 != 200 {
                return false;
            }
            let st1: Value = serde_json::from_str(&b1).unwrap_or(Value::Null);
            let st2: Value = serde_json::from_str(&b2).unwrap_or(Value::Null);
            let lat1 = st1["coordinates"]["lat"].as_f64().unwrap_or(0.0);
            let lon1 = st1["coordinates"]["lon"].as_f64().unwrap_or(0.0);
            let lat2 = st2["coordinates"]["lat"].as_f64().unwrap_or(0.0);
            (lat1 - 34.9459).abs() < 1e-4
                && (lon1 - (-106.4572)).abs() < 1e-4
                && (lat2 - 45.0).abs() < 1e-4
        },
    )
    .expect("wait watcher");

    // Verify live reload --json after updating inventory.
    fs::write(
        root.join("etc/inventory/stations.xml"),
        stationxml_payload(true),
    )
    .expect("update stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync reload");
    let reload_out = run_crustcomp(&crustcomp, &root, &["reload", "--json"]).expect("reload");
    let reload_json: Value = serde_json::from_slice(&reload_out.stdout).expect("parse reload json");
    let reloaded = reload_json["reloaded"].as_array().expect("reloaded array");
    assert_eq!(reloaded.len(), 3);
    for item in reloaded {
        assert_eq!(item["ok"].as_bool(), Some(true));
        assert_eq!(item["inventory"]["stations"].as_u64(), Some(3));
    }

    // Open a live SeedLink v3 single-station stream for XX_TEST to verify live revocation on SetScope.
    let mut v3_live = TcpStream::connect(("127.0.0.1", sl_port)).expect("connect seedcrust v3");
    v3_live
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("set timeout");
    v3_live
        .write_all(b"STATION TEST XX\r\nDATA\r\nEND\r\n")
        .expect("write v3 commands");
    let mut ok_ack = [0u8; 8];
    v3_live.read_exact(&mut ok_ack).expect("read OK+OK");
    assert_eq!(&ok_ack, b"OK\r\nOK\r\n");

    // Inject a live XX.TEST packet and verify it arrives on the v3 stream.
    write_fifo_record(
        &fifo_path,
        &make_ms2("XX", "TEST", "BHZ", 4, 30).expect("ms2"),
    )
    .expect("write fifo");
    let mut sl_pkt = [0u8; 520];
    v3_live.read_exact(&mut sl_pkt).expect("read SL packet");
    assert!(sl_pkt.starts_with(b"SL"));

    // Apply live Scope filter `net:IU` across all three plugins.
    for p in PLUGINS {
        run_crustcomp(&crustcomp, &root, &["plugin", "set-scope", p, "net:IU"]).expect("set scope");
    }

    // Verify visible-stations on seedcrust reports only IU.ANMO.
    let vis_out = run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "visible-stations", "seedcrust", "--json"],
    )
    .expect("visible stations");
    let vis_json: Value = serde_json::from_slice(&vis_out.stdout).expect("visible json");
    assert_eq!(vis_json["visible_stations"], serde_json::json!(["IU.ANMO"]));

    // Verify active v3 live stream on XX_TEST was immediately revoked/closed (EOF without timeout).
    let mut tail = Vec::new();
    v3_live
        .read_to_end(&mut tail)
        .expect("expected SeedLink v3 session to close cleanly (EOF) on SetScope revocation");

    // Verify SeedLink CAT excludes XX TEST.
    let mut cat_tcp = TcpStream::connect(("127.0.0.1", sl_port)).expect("connect seedcrust cat");
    cat_tcp.write_all(b"CAT\r\n").expect("write CAT");
    let mut cat_buf = Vec::new();
    let mut chunk = [0u8; 512];
    loop {
        let r = cat_tcp.read(&mut chunk).expect("read CAT");
        if r == 0 {
            break;
        }
        cat_buf.extend_from_slice(&chunk[..r]);
        if cat_buf.ends_with(b"END") {
            break;
        }
    }
    let cat_str = String::from_utf8_lossy(&cat_buf);
    assert!(
        cat_str.contains("IU ANMO"),
        "CAT missing IU ANMO: {cat_str}"
    );
    assert!(
        !cat_str.contains("XX TEST"),
        "CAT leaked scoped-out XX TEST: {cat_str}"
    );

    // Verify crust-watcher hides XX_TEST (404) while keeping IU_ANMO (200).
    let (c_iu, _) = http_get(http_addr, "/api/v1/stations/IU_ANMO").expect("get iu");
    let (c_xx, _) = http_get(http_addr, "/api/v1/stations/XX_TEST").expect("get xx");
    let (c_sum, b_sum) = http_get(http_addr, "/api/v1/summary").expect("get sum");
    assert_eq!(c_iu, 200);
    assert_eq!(c_xx, 404);
    assert_eq!(c_sum, 200);
    let sum_filtered: Value = serde_json::from_str(&b_sum).expect("summary json");
    assert_eq!(sum_filtered["total_stations"].as_u64(), Some(1));

    // Verify crustarc ignores XX_TEST while net:IU scope is active.
    let mut xx_files_before = Vec::new();
    collect_files_recursive(&archive_root, &mut xx_files_before);
    let xx_file = xx_files_before
        .into_iter()
        .find(|p| p.to_string_lossy().contains("XX.TEST.00.BHZ.D"))
        .expect("xx file");
    let len_before = fs::metadata(&xx_file).expect("xx metadata").len();
    write_fifo_record(
        &fifo_path,
        &make_ms2("XX", "TEST", "BHZ", 9, 99).expect("ms2"),
    )
    .expect("write fifo");
    thread::sleep(Duration::from_millis(300));
    let len_after = fs::metadata(&xx_file).expect("xx metadata after").len();
    assert_eq!(
        len_before, len_after,
        "crustarc archived scoped-out XX_TEST record"
    );

    // Clear scope and verify AssignStations fencing on seedcrust.
    run_crustcomp(&crustcomp, &root, &["plugin", "set-scope", "seedcrust"]).expect("clear scope");
    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "plugin",
            "assign-stations",
            "seedcrust",
            "--generation",
            "1",
            "XX.TEST",
        ],
    )
    .expect("assign stations");
    let vis_assigned = run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "visible-stations", "seedcrust", "--json"],
    )
    .expect("visible assigned");
    let vis_assigned_json: Value =
        serde_json::from_slice(&vis_assigned.stdout).expect("visible assigned json");
    assert_eq!(
        vis_assigned_json["visible_stations"],
        serde_json::json!(["XX.TEST"])
    );

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop");
    let stopped = status_json(&crustcomp, &root).expect("status stopped");
    assert_eq!(stopped["daemon_running"].as_bool(), Some(false));
}

#[test]
fn distributed_processing_only_node_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-dist-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let acq_root = tmp.path().join("acq");
    let proc_root = tmp.path().join("proc");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &PLUGINS, false)
        .expect("build temp marketplace");

    // Generate self-signed TLS certificate for acquisition node `localhost`.
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("rcgen");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let tls_dir = tmp.path().join("tls");
    fs::create_dir_all(&tls_dir).expect("create tls dir");
    let cert_path = tls_dir.join("server.crt");
    let key_path = tls_dir.join("server.key");
    fs::write(&cert_path, cert_pem.as_bytes()).expect("write cert");
    fs::write(&key_path, key_pem.as_bytes()).expect("write key");

    // Node 1: Acquisition node running seedcrust with TLS + USERPASS auth.
    let inv_xml = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &acq_root,
        &mkt_dir,
        &[("stations.xml", &inv_xml)],
        &[&["seedcrust@seedcrust"]],
    )
    .expect("init acq node");

    let acq_tcp_port = alloc_free_port().expect("acq tcp port");
    let acq_tls_port = alloc_free_port().expect("acq tls port");
    let fifo_path = acq_root.join("var/run/ingest.fifo");
    let dist_cred = format!("{}-fixture-input", "procnode");
    let pw_hash = sha256_password_hash(&dist_cred);

    fs::write(
        acq_root.join("etc/plugins/seedcrust.toml"),
        format!(
            r#"[server]
bind_addr = "127.0.0.1"
port = {acq_tcp_port}
tls_enabled = true
tls_bind_addr = "127.0.0.1"
tls_port = {acq_tls_port}
tls_cert_path = "{}"
tls_key_path = "{}"
require_auth = true

[[auth.users]]
username = "procnode"
password_hash = "{pw_hash}"
allow_stations = ["IU_ANMO"]

[ringbuffer]
size_bytes = 262144

[shm]
enabled = false

[[drivers.mseedfifo]]
name = "fifo_in"
enabled = true
fifo_path = "{}"
create_fifo = true
reopen_on_eof = true
"#,
            cert_path.display(),
            key_path.display(),
            fifo_path.display()
        ),
    )
    .expect("write acq seedcrust.toml");

    run_crustcomp(&crustcomp, &acq_root, &["enable", "seedcrust"]).expect("enable acq");
    let _acq_guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: acq_root.clone(),
    };
    run_crustcomp(&crustcomp, &acq_root, &["start"]).expect("start acq");
    wait_plugins_healthy(&crustcomp, &acq_root, &["seedcrust"], 2).expect("acq healthy");

    // Inject IU.ANMO (allowed) and XX.TEST (not allowed for procnode).
    write_fifo_record(
        &fifo_path,
        &make_ms2("IU", "ANMO", "BHZ", 5, 42).expect("ms2"),
    )
    .expect("write fifo");
    write_fifo_record(
        &fifo_path,
        &make_ms2("XX", "TEST", "BHZ", 6, 43).expect("ms2"),
    )
    .expect("write fifo");

    // Node 2: Processing-only node WITHOUT seedcrust installed!
    let proc_inv_xml = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &proc_root,
        &mkt_dir,
        &[("stations.xml", &proc_inv_xml)],
        &[&["crustarc@seedcrust"], &["crust-watcher@seedcrust"]],
    )
    .expect("init proc node");

    // Assert seedcrust is NOT installed on Node 2.
    let list_out = run_crustcomp(&crustcomp, &proc_root, &["plugin", "list"]).expect("plugin list");
    let list_txt = String::from_utf8_lossy(&list_out.stdout);
    assert!(!list_txt.lines().any(|l| l.starts_with("seedcrust ")));
    assert!(!proc_root.join("plugins/seedcrust").exists());

    let proc_http_port = alloc_free_port().expect("proc http port");
    let proc_http_addr: SocketAddr = format!("127.0.0.1:{proc_http_port}")
        .parse()
        .expect("proc http addr");

    fs::write(
        proc_root.join("etc/plugins/crustarc.toml"),
        format!(
            r#"source = "slinks"
seedlink_url = "slinks://localhost:{acq_tls_port}"
auth = "USERPASS procnode {dist_cred}"
tls_ca_file = "{}"
state_file = "var/data/crustarc/crustarc.state"
state_format = "v2"
state_interval = 1
buffer_blocks = 0

[[archives]]
layout = "sds"
path = "var/data/archive"
"#,
            cert_path.display()
        ),
    )
    .expect("write proc crustarc.toml");

    fs::write(
        proc_root.join("etc/plugins/crust-watcher.toml"),
        format!(
            r#"[http]
bind = "127.0.0.1:{proc_http_port}"

[polling]
interval_secs = 1
persist_interval_secs = 1

[[targets]]
name = "remote-acq"
endpoint = "slinks://localhost:{acq_tls_port}"
stations = ["*"]
live_stream = true
group = "remote"
username = "procnode"
password = "{dist_cred}"
ca_cert = "{}"
"#,
            cert_path.display()
        ),
    )
    .expect("write proc crust-watcher.toml");

    run_crustcomp(
        &crustcomp,
        &proc_root,
        &["enable", "crustarc", "crust-watcher"],
    )
    .expect("enable proc");
    let _proc_guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: proc_root.clone(),
    };
    run_crustcomp(&crustcomp, &proc_root, &["start"]).expect("start proc");
    wait_plugins_healthy(&crustcomp, &proc_root, &["crustarc", "crust-watcher"], 2)
        .expect("proc healthy");
    // Allow TLS + SeedLink v4 AUTH handshake to settle, then inject live records into Node 1.
    thread::sleep(Duration::from_millis(400));
    write_fifo_record(
        &fifo_path,
        &make_ms2("IU", "ANMO", "BHZ", 7, 50).expect("ms2"),
    )
    .expect("write fifo");
    write_fifo_record(
        &fifo_path,
        &make_ms2("XX", "TEST", "BHZ", 8, 51).expect("ms2"),
    )
    .expect("write fifo");

    // Verify standalone crustarc archived IU.ANMO over slinks:// (and did NOT receive restricted XX.TEST).
    let proc_archive_root = proc_root.join("var/data/archive");
    let proc_state_path = proc_root.join("var/data/crustarc/crustarc.state");
    wait_until_with_logs(
        Duration::from_secs(10),
        "distributed crustarc SDS archive and #V2 state file over slinks://",
        &[&acq_root, &proc_root],
        || {
            let mut files = Vec::new();
            collect_files_recursive(&proc_archive_root, &mut files);
            let has_iu = files
                .iter()
                .any(|p| p.to_string_lossy().contains("IU.ANMO.00.BHZ.D"));
            let has_xx = files
                .iter()
                .any(|p| p.to_string_lossy().contains("XX.TEST.00.BHZ.D"));
            let state_ok = fs::read_to_string(&proc_state_path)
                .is_ok_and(|s| s.starts_with("#V2 ") && s.contains("IU_ANMO"));
            has_iu && !has_xx && state_ok
        },
    )
    .expect("wait proc archive");

    // Verify standalone crust-watcher reports IU_ANMO with coordinates over slinks://.
    wait_until(
        Duration::from_secs(10),
        "distributed crust-watcher station detail over slinks://",
        || {
            let Ok((code, body)) = http_get(proc_http_addr, "/api/v1/stations/IU_ANMO") else {
                return false;
            };
            if code != 200 {
                return false;
            }
            let st: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            let lat = st["coordinates"]["lat"].as_f64().unwrap_or(0.0);
            (lat - 34.9459).abs() < 1e-4
        },
    )
    .expect("wait proc watcher");

    // Verify direct crust-recordstream consumer pulls waveforms over slinks:// (TLS + AUTH).
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    rt.block_on(async {
        let mut ep = SeedLinkEndpoint::tls("localhost", acq_tls_port);
        ep.protocol = ProtocolPreference::PinV4;
        ep.auth = Some(AuthCredentials::UserPass {
            username: "procnode".to_string(),
            password: dist_cred.clone(),
        });
        ep.tls_options = TlsClientOptions {
            ca_pem: Some(cert_pem.into_bytes()),
            use_native_roots: false,
            use_libslink_env: false,
            ..Default::default()
        };
        let mut cfg = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(ep),
            vec![StreamConfig {
                station_id: "*".to_string(),
                selectors: Vec::new(),
                last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
                last_timestamp: None,
            }],
        );
        cfg.dialup = true;
        let mut rs = RecordStream::connect(cfg).await.expect("connect slinks");
        let rec1 = rs
            .next_record()
            .await
            .expect("next_record 1")
            .expect("record 1");
        assert_eq!(rec1.station_id, "IU_ANMO");
        let rec2 = rs
            .next_record()
            .await
            .expect("next_record 2")
            .expect("record 2");
        assert_eq!(rec2.station_id, "IU_ANMO");
        assert!(rs.next_record().await.expect("end").is_none());
    });

    run_crustcomp(&crustcomp, &proc_root, &["stop"]).expect("stop proc");
    run_crustcomp(&crustcomp, &acq_root, &["stop"]).expect("stop acq");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crust_watcher_default_live_stream_false_v4_info_polling_against_seedcrust() {
    let dir = TempDir::new().expect("tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("root");
    crust_config::init_root(&root).expect("init_root");

    let mut sc_cfg = SeedcrustConfig::default();
    sc_cfg.server.bind_addr = "127.0.0.1".into();
    sc_cfg.server.port = 0;
    sc_cfg.ringbuffer.size_bytes = 262_144;
    sc_cfg.shm.enabled = false;

    let svc = SeedcrustService::start(sc_cfg, &root, None)
        .await
        .expect("start seedcrust");

    svc.pipeline
        .ingest_record(&make_ms2("IU", "ANMO", "BHZ", 10, 1).expect("ms2"))
        .expect("ingest IU_ANMO BHZ");
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_TEST_00_H_H_Z", 20, 2).expect("ms3"))
        .expect("ingest XX_TEST HHZ");

    let target = TargetConfig {
        name: "seedcrust-v4".into(),
        endpoint: format!("slink://127.0.0.1:{}", svc.tcp_addr.port()),
        group: Some("v4-poll".into()),
        ..Default::default()
    };
    assert!(
        !target.live_stream,
        "TargetConfig::default().live_stream must default to false"
    );

    let watcher_cfg = WatcherConfig {
        targets: vec![target.clone()],
        ..Default::default()
    };
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(
        watcher_cfg,
        InventoryLookup::default(),
    )));

    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind watcher http");
    let http_addr = http_listener.local_addr().expect("watcher http addr");

    let (stop_tx, mut stop_rx_http) = tokio::sync::watch::channel(false);
    let stop_rx_poll = stop_tx.subscribe();

    let http_store = Arc::clone(&store);
    let http_task = tokio::spawn(async move {
        let app = build_router(http_store);
        let _ = axum::serve(http_listener, app)
            .with_graceful_shutdown(async move {
                while !*stop_rx_http.borrow() {
                    if stop_rx_http.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    let poll_store = Arc::clone(&store);
    let unused_shm = dir.path().join("unused.shm");
    let poll_task = tokio::spawn(async move {
        run_target_loop(
            target,
            unused_shm,
            PollingConfig {
                interval_secs: 1,
                ..Default::default()
            },
            poll_store,
            stop_rx_poll,
        )
        .await;
    });

    // Wait for initial SeedLink v4 INFO STREAMS JSON poll to populate both stations & streams.
    let deadline = Instant::now() + Duration::from_secs(10);
    let (stations_json, streams_json) = loop {
        let (sc, sb) = tokio::task::spawn_blocking(move || http_get(http_addr, "/api/v1/stations"))
            .await
            .expect("http stations join")
            .expect("http stations");
        let (stc, stb) =
            tokio::task::spawn_blocking(move || http_get(http_addr, "/api/v1/streams"))
                .await
                .expect("http streams join")
                .expect("http streams");
        if sc == 200 && stc == 200 {
            let sj: Value = serde_json::from_str(&sb).expect("stations json");
            let stj: Value = serde_json::from_str(&stb).expect("streams json");
            if sj["count"].as_u64() == Some(2) && stj["count"].as_u64() == Some(2) {
                break (sj, stj);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for crust-watcher v4 INFO polling with live_stream=false"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let stations = stations_json["stations"]
        .as_array()
        .expect("stations array");
    let iu_sta = stations
        .iter()
        .find(|s| s["id"].as_str() == Some("IU_ANMO"))
        .expect("IU_ANMO in /api/v1/stations");
    assert_eq!(iu_sta["network"].as_str(), Some("IU"));
    assert_eq!(iu_sta["station"].as_str(), Some("ANMO"));
    assert_eq!(iu_sta["primary_band"].as_str(), Some("BH"));
    assert_eq!(iu_sta["stream_count"].as_u64(), Some(1));
    assert!(iu_sta["last_data"].as_str().is_some());
    assert!(iu_sta["last_feed"].as_str().is_some());
    assert!(
        iu_sta["data_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        iu_sta["feed_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        iu_sta["diff_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );

    let xx_sta = stations
        .iter()
        .find(|s| s["id"].as_str() == Some("XX_TEST"))
        .expect("XX_TEST in /api/v1/stations");
    assert_eq!(xx_sta["network"].as_str(), Some("XX"));
    assert_eq!(xx_sta["station"].as_str(), Some("TEST"));
    assert_eq!(xx_sta["primary_band"].as_str(), Some("HH"));
    assert_eq!(xx_sta["stream_count"].as_u64(), Some(1));
    assert!(
        xx_sta["data_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        xx_sta["feed_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        xx_sta["diff_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );

    let streams = streams_json["streams"].as_array().expect("streams array");
    let bhz = streams
        .iter()
        .find(|s| s["station"].as_str() == Some("ANMO") && s["channel"].as_str() == Some("BHZ"))
        .expect("IU_ANMO BHZ in /api/v1/streams");
    assert_eq!(bhz["network"].as_str(), Some("IU"));
    assert_eq!(bhz["location"].as_str(), Some("00"));
    assert_eq!(bhz["band"].as_str(), Some("BH"));
    assert_eq!(bhz["data_type"].as_str(), Some("D"));
    assert!(bhz["begin_time"].as_str().is_some());
    assert!(bhz["last_data"].as_str().is_some());
    assert!(bhz["last_feed"].as_str().is_some());
    assert!(
        bhz["data_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        bhz["feed_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        bhz["diff_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );

    let hhz = streams
        .iter()
        .find(|s| s["station"].as_str() == Some("TEST") && s["channel"].as_str() == Some("HHZ"))
        .expect("XX_TEST HHZ in /api/v1/streams");
    assert_eq!(hhz["network"].as_str(), Some("XX"));
    assert_eq!(hhz["location"].as_str(), Some("00"));
    assert_eq!(hhz["band"].as_str(), Some("HH"));
    assert_eq!(hhz["data_type"].as_str(), Some("D"));
    assert!(hhz["begin_time"].as_str().is_some());
    assert!(hhz["last_data"].as_str().is_some());
    assert!(hhz["last_feed"].as_str().is_some());
    assert!(
        hhz["data_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        hhz["feed_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );
    assert!(
        hhz["diff_latency_secs"]
            .as_f64()
            .is_some_and(f64::is_finite)
    );

    // Ingest a newer IU_ANMO BHZ record and verify subsequent v4 INFO poll advances last_data & last_feed.
    let initial_last_data = bhz["last_data"]
        .as_str()
        .expect("initial last_data")
        .to_string();
    svc.pipeline
        .ingest_record(&make_ms2("IU", "ANMO", "BHZ", 35, 3).expect("ms2"))
        .expect("ingest newer IU_ANMO BHZ");

    let advance_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (stc, stb) =
            tokio::task::spawn_blocking(move || http_get(http_addr, "/api/v1/streams?sta=ANMO"))
                .await
                .expect("http filtered streams join")
                .expect("http filtered streams");
        if stc == 200 {
            let stj: Value = serde_json::from_str(&stb).expect("filtered streams json");
            if let Some(s) = stj["streams"].as_array().and_then(|a| a.first())
                && s["last_data"].as_str() != Some(initial_last_data.as_str())
            {
                assert!(
                    s["diff_latency_secs"]
                        .as_f64()
                        .is_some_and(|v| v.is_finite() && v > 0.0),
                    "expected positive diff_latency_secs after poll advance, got {:?}",
                    s["diff_latency_secs"]
                );
                break;
            }
        }
        assert!(
            Instant::now() < advance_deadline,
            "timed out waiting for subsequent v4 INFO poll to advance last_data"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let _ = stop_tx.send(true);
    let _ = poll_task.await;
    let _ = http_task.await;
}

#[test]
#[ignore = "footprint and throughput benchmark run explicitly for MAP.md measurements"]
fn benchmark_ringbuffer_shm_and_rss() {
    let ws = workspace_root().expect("workspace root");
    let tmp = short_temp_dir("sc-bench-").expect("tempdir");

    // 1. Measure sustained Ringbuffer + shm:// ingestion throughput.
    let rb_path = tmp.path().join("bench-ring.bin");
    let shm_path = tmp.path().join("bench.shm");
    let ring = std::sync::Arc::new(std::sync::RwLock::new(
        RingBuffer::open_or_create(&rb_path, 32 * 1024 * 1024).expect("ring"),
    ));
    let egress = std::sync::Arc::new(ShmEgress::create(&shm_path, 4096, 4352).expect("shm egress"));
    let pipeline = IngestPipeline::new(ring, Some(egress));
    let sample = make_ms2("IU", "ANMO", "BHZ", 1, 100).expect("ms2");

    let count: u64 = 50_000;
    let t0 = Instant::now();
    for _ in 0..count {
        pipeline.ingest_record(&sample).expect("ingest");
    }
    let elapsed = t0.elapsed();
    let rps = count as f64 / elapsed.as_secs_f64();
    println!("BENCH_THROUGHPUT: {count} records in {elapsed:?} = {rps:.1} records/sec");

    // 1b. Measure sustained post-wrap Ringbuffer + shm:// throughput across >=2x wraparound.
    let wrap_rb_path = tmp.path().join("bench-ring-wrap.bin");
    let wrap_shm_path = tmp.path().join("bench-wrap.shm");
    let wrap_ring = std::sync::Arc::new(std::sync::RwLock::new(
        RingBuffer::open_or_create(&wrap_rb_path, 16 * 1024 * 1024).expect("wrap ring"),
    ));
    let wrap_egress =
        std::sync::Arc::new(ShmEgress::create(&wrap_shm_path, 4096, 4352).expect("wrap shm"));
    let wrap_pipeline = IngestPipeline::new(std::sync::Arc::clone(&wrap_ring), Some(wrap_egress));

    let wrap_count: u64 = 100_000;
    let t_wrap = Instant::now();
    for _ in 0..wrap_count {
        wrap_pipeline.ingest_record(&sample).expect("wrap ingest");
    }
    let wrap_elapsed = t_wrap.elapsed();
    let wrap_rps = wrap_count as f64 / wrap_elapsed.as_secs_f64();
    {
        let guard = wrap_ring.read().expect("wrap ring read");
        let oldest = guard.oldest_seq().expect("oldest_seq");
        let newest = guard.newest_seq().expect("newest_seq");
        assert!(
            oldest > 1,
            "expected ringbuffer wrap-around eviction, got oldest_seq={oldest}"
        );
        assert_eq!(newest, wrap_count);
        assert!(
            (guard.len() as u64) < wrap_count / 2,
            "expected >=2x wraparound (len={}, total={wrap_count})",
            guard.len()
        );
    }
    println!(
        "BENCH_WRAP_THROUGHPUT: {wrap_count} records in {wrap_elapsed:?} = {wrap_rps:.1} records/sec"
    );

    // 2. Measure idle VmRSS of stripped/release binaries under crustcompd if release binaries exist.
    let Some(crustcomp) = find_crustcomp_bin() else {
        println!("BENCH_RSS: crustcomp not found");
        return;
    };
    let release_missing = PLUGINS
        .iter()
        .any(|p| !ws.join("target/release").join(p).is_file());
    if release_missing {
        println!("BENCH_RSS: release binaries missing");
        return;
    }

    let mkt_dir = tmp.path().join("mkt");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &PLUGINS, true)
        .expect("build temp marketplace");

    let root = tmp.path().join("root");
    let inv_xml = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("stations.xml", &inv_xml)],
        &[&["--bundle", "acquisition@seedcrust"]],
    )
    .expect("init bench node");

    let sl_port = alloc_free_port().expect("sl port");
    let http_port = alloc_free_port().expect("http port");
    let mut sc = SeedcrustConfig::default();
    sc.server.bind_addr = "127.0.0.1".into();
    sc.server.port = sl_port;
    let _ = sc.ringbuffer_path(&CrustRoot::from_path(&root).expect("root"));
    fs::write(
        root.join("etc/plugins/seedcrust.toml"),
        format!("[server]\nbind_addr = \"127.0.0.1\"\nport = {sl_port}\n"),
    )
    .expect("seedcrust.toml");
    fs::write(
        root.join("etc/plugins/crustarc.toml"),
        format!("seedlink_url = \"slink://127.0.0.1:{sl_port}\"\n"),
    )
    .expect("crustarc.toml");
    fs::write(
        root.join("etc/plugins/crust-watcher.toml"),
        format!(
            "[http]\nbind = \"127.0.0.1:{http_port}\"\n\n[[targets]]\nname = \"local\"\nendpoint = \"slink://127.0.0.1:{sl_port}\"\nstations = [\"*\"]\n"
        ),
    )
    .expect("crust-watcher.toml");

    run_crustcomp(
        &crustcomp,
        &root,
        &["enable", "seedcrust", "crustarc", "crust-watcher"],
    )
    .expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    run_crustcomp(&crustcomp, &root, &["start"]).expect("start");
    let st = wait_plugins_healthy(&crustcomp, &root, &PLUGINS, 2).expect("healthy");
    thread::sleep(Duration::from_secs(1));

    for p in st["plugins"].as_array().expect("plugins array") {
        let name = p["name"].as_str().expect("name");
        let pid = p["pid"].as_u64().expect("pid");
        let vmrss_kib = read_proc_vmrss_kib(pid).expect("read VmRSS");
        println!("BENCH_RSS: {name} pid={pid} VmRSS={vmrss_kib} kB");
    }
    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop");
}

/// `count` distinct IU.ANMO records, one second apart, starting at record `first`.
fn anmo_records(first: u32, count: u32) -> Vec<Vec<u8>> {
    (first..first + count)
        .map(|i| {
            let time = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, (i / 60) as u8, (i % 60) as u8, 0)
                .expect("record time");
            make_ms2_at("IU", "ANMO", "00", "BHZ", time, 100.0, &[i as i32; 4]).expect("ms2")
        })
        .collect()
}

/// Waits until the SDS archive holds exactly the records `0..count`, each once.
fn wait_archived(root: &Path, count: u32) {
    let mut want = anmo_records(0, count)
        .iter()
        // Bytes 0..6 are the sequence number, which seedcrust rewrites.
        .map(|r| r[20..].to_vec())
        .collect::<Vec<_>>();
    want.sort();
    wait_until_with_logs(
        Duration::from_secs(20),
        &format!("{count} archived records"),
        &[root],
        || {
            let mut files = Vec::new();
            collect_files_recursive(&root.join("var/data/archive"), &mut files);
            let mut got = files
                .iter()
                .flat_map(|f| {
                    let bytes = fs::read(f).unwrap_or_default();
                    bytes
                        .chunks(512)
                        .filter(|r| r.len() == 512)
                        .map(|r| r[20..].to_vec())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            got.sort();
            got == want
        },
    )
    .expect("archive");
}

/// The defaults (`source = "auto"`) on a new root: whichever of server and consumers starts
/// first, nothing is lost, the consumers use `shm://`, and saved state wins after a restart.
#[test]
fn first_start_in_either_order_archives_every_record() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&PLUGINS) else {
        return;
    };
    let tmp = short_temp_dir("sc-first-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &PLUGINS, false)
        .expect("build temp marketplace");

    for consumers_first in [true, false] {
        let root = tmp.path().join(format!("root-{consumers_first}"));
        let inv_xml = stationxml_payload(false);
        init_supervisor_node(
            &crustcomp,
            &root,
            &mkt_dir,
            &[("stations.xml", &inv_xml)],
            &[&["--bundle", "acquisition@seedcrust"]],
        )
        .expect("init node");
        let sl_port = alloc_free_port().expect("sl port");
        let http_port = alloc_free_port().expect("http port");
        let fifo = root.join("var/run/ingest.fifo");
        let url = format!("slink://127.0.0.1:{sl_port}");
        for (plugin, toml) in [
            (
                "seedcrust",
                format!(
                    "[server]\nbind_addr = \"127.0.0.1\"\nport = {sl_port}\n\n[[drivers.mseedfifo]]\nname = \"fifo_in\"\nenabled = true\nfifo_path = \"{}\"\ncreate_fifo = true\nreopen_on_eof = true\n",
                    fifo.display()
                ),
            ),
            (
                "crustarc",
                format!(
                    "seedlink_url = \"{url}\"\nretention_days = 0\nsync_interval_secs = 1\nidle_flush_secs = 1\n"
                ),
            ),
            (
                "crust-watcher",
                format!(
                    "[http]\nbind = \"127.0.0.1:{http_port}\"\n\n[[targets]]\nname = \"local\"\nendpoint = \"auto\"\nseedlink_url = \"{url}\"\nstations = [\"*\"]\n"
                ),
            ),
        ] {
            fs::write(root.join(format!("etc/plugins/{plugin}.toml")), toml).expect("config");
        }
        let cc = |args: &[&str]| run_crustcomp(&crustcomp, &root, args).expect("crustcomp");
        cc(&["enable", "seedcrust", "crustarc", "crust-watcher"]);
        let _guard = SupervisorGuard {
            crustcomp: crustcomp.clone(),
            root: root.clone(),
        };
        let send = |first: u32, count: u32| {
            write_fifo_record(&fifo, &anmo_records(first, count).concat()).expect("write fifo");
        };

        if consumers_first {
            cc(&["start", "crustarc", "crust-watcher"]);
            thread::sleep(Duration::from_secs(2));
            cc(&["start", "seedcrust"]);
        } else {
            cc(&["start", "seedcrust"]);
            wait_plugins_healthy(&crustcomp, &root, &["seedcrust"], 2).expect("healthy");
            send(0, 30);
            cc(&["start", "crustarc", "crust-watcher"]);
        }
        wait_plugins_healthy(&crustcomp, &root, &PLUGINS, 2).expect("healthy");
        if consumers_first {
            send(0, 30);
        }
        wait_archived(&root, 30);
        let http_addr: SocketAddr = format!("127.0.0.1:{http_port}").parse().expect("addr");
        // Record 29, sent before anything else, ends at 12:00:29: the watcher really read it.
        wait_until(
            Duration::from_secs(20),
            "watcher saw the first records",
            || {
                http_get(http_addr, "/api/v1/streams")
                    .is_ok_and(|(code, body)| code == 200 && body.contains("2024-06-15T12:00:29"))
            },
        )
        .expect("watcher");
        let log = fs::read_to_string(root.join("var/log/crustarc.log")).expect("crustarc log");
        assert!(log.contains("auto attached to local shm://"), "{log}");
        assert!(!log.contains("falling back"), "{log}");
        // Restart with a State File while the old ring file is still there. The default order
        // starts both consumers before seedcrust.
        cc(&["stop"]);
        cc(&["start"]);
        wait_plugins_healthy(&crustcomp, &root, &PLUGINS, 2).expect("healthy");
        send(30, 30);
        wait_archived(&root, 60);

        // Records received while crustarc was down, then a "reboot" that empties shm://: the
        // State File says where to resume.
        cc(&["stop", "crustarc"]);
        send(60, 30);
        thread::sleep(Duration::from_secs(1));
        cc(&["stop"]);
        // Only the ring this test made, in its own temporary root.
        fs::remove_file(shm_dir(&root).join("seedcrust-waveforms.shm")).expect("remove ring");
        cc(&["start"]);
        wait_plugins_healthy(&crustcomp, &root, &PLUGINS, 2).expect("healthy");
        send(90, 30);
        wait_archived(&root, 120);
    }
}
