#![forbid(unsafe_code)]

//! End-to-end test helpers and shared Supervisor harnesses for the SeedCrust Marketplace
//! and `crustcompd` Supervisor.

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant};

use crust_marketplace::{PluginManifest, sha256_hex};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3};
use ring::digest::{SHA256, digest};
use serde_json::Value;
use tempfile::TempDir;

/// Acquisition Bundle plugin set (`seedcrust`, `crustarc`, `crust-watcher`).
pub const ACQUISITION_PLUGINS: [&str; 3] = ["seedcrust", "crustarc", "crust-watcher"];

/// Webservices Bundle plugin set (`crust-fdsnws`).
pub const WEBSERVICES_PLUGINS: [&str; 1] = ["crust-fdsnws"];

/// Full SeedCrust Marketplace plugin set across `acquisition` and `webservices`.
pub const ALL_PLUGINS: [&str; 4] = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"];

/// Return the workspace root directory containing `Cargo.toml` and `marketplace.toml`.
pub fn workspace_root() -> Result<PathBuf, String> {
    let rust_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .ok_or_else(|| "missing rust directory".to_string())?;
    rust_dir
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "missing workspace root".to_string())
}

/// Locate the `crustcomp` CLI binary via `CRUSTCOMP_BIN`, `PATH`, or `~/.local/bin/crustcomp`.
pub fn find_crustcomp_bin() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("CRUSTCOMP_BIN") {
        let p = PathBuf::from(explicit);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("crustcomp");
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let cand = PathBuf::from(home).join(".local/bin/crustcomp");
        if cand.is_file() {
            return Some(cand);
        }
    }
    None
}

/// Locate a compiled plugin binary under `target/debug` or `target/release`.
pub fn find_plugin_bin(root: &Path, name: &str, prefer_release: bool) -> Option<PathBuf> {
    let (first, second) = if prefer_release {
        (
            root.join("target/release").join(name),
            root.join("target/debug").join(name),
        )
    } else {
        (
            root.join("target/debug").join(name),
            root.join("target/release").join(name),
        )
    };
    if first.is_file() {
        Some(first)
    } else if second.is_file() {
        Some(second)
    } else {
        None
    }
}

/// Verify `crustcomp` and all requested plugin binaries are present; return `(crustcomp, workspace_root)`.
pub fn ensure_test_prerequisites(plugins: &[&str]) -> Option<(PathBuf, PathBuf)> {
    let crustcomp = find_crustcomp_bin()?;
    let ws = workspace_root().ok()?;
    for p in plugins {
        if find_plugin_bin(&ws, p, false).is_none() {
            eprintln!("skipping supervisor E2E: missing compiled binary for {p}");
            return None;
        }
    }
    Some((crustcomp, ws))
}

/// Bind an ephemeral localhost TCP port and return its port number.
pub fn alloc_free_port() -> Result<u16, String> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .map_err(|e| format!("failed to bind ephemeral port: {e}"))?;
    listener
        .local_addr()
        .map(|addr| addr.port())
        .map_err(|e| format!("failed to query local_addr: {e}"))
}

/// Create a temporary directory with a short path under `/tmp` so Unix sockets fit within `sun_path`.
pub fn short_temp_dir(prefix: &str) -> Result<TempDir, String> {
    let base = if std::env::temp_dir().to_string_lossy().len() < 40 {
        std::env::temp_dir()
    } else {
        PathBuf::from("/tmp")
    };
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(base)
        .map_err(|e| format!("failed creating short tempdir: {e}"))
}

/// Run a command and return its `Output`, returning an error message if it fails.
pub fn run_cmd(bin: &Path, args: &[&str]) -> Result<Output, String> {
    output_of(Command::new(bin).args(args), bin, args)
}

fn output_of(command: &mut Command, bin: &Path, args: &[&str]) -> Result<Output, String> {
    let out = command
        .output()
        .map_err(|e| format!("failed running {} {:?}: {e}", bin.display(), args))?;
    if !out.status.success() {
        return Err(format!(
            "{} {:?} failed ({}):\nstdout: {}\nstderr: {}",
            bin.display(),
            args,
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(out)
}

/// The `shm://` directory of a test node: inside its own root, never one shared with other nodes.
pub fn shm_dir(root: &Path) -> PathBuf {
    root.join("shm")
}

/// Run `crustcomp --root <root> <args...>` and return its `Output`. The daemon it may start
/// inherits [`shm_dir`], whatever `CRUSTCOMP_SHM_DIR` the caller has set.
pub fn run_crustcomp(crustcomp: &Path, root: &Path, args: &[&str]) -> Result<Output, String> {
    let root_str = root.to_string_lossy().into_owned();
    let mut full = vec!["--root", &root_str];
    full.extend_from_slice(args);
    let mut command = Command::new(crustcomp);
    command.args(&full).env("CRUSTCOMP_SHM_DIR", shm_dir(root));
    output_of(&mut command, crustcomp, &full)
}

/// RAII guard that stops `crustcompd` for `root` when dropped.
pub struct SupervisorGuard {
    pub crustcomp: PathBuf,
    pub root: PathBuf,
}

impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        let _ = Command::new(&self.crustcomp)
            .arg("--root")
            .arg(&self.root)
            .arg("stop")
            .output();
    }
}

fn format_toml_string(val: &str) -> String {
    toml::Value::String(val.to_string()).to_string()
}

fn format_toml_string_array(items: &[String]) -> String {
    items
        .iter()
        .map(|s| format_toml_string(s))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Package the requested `plugins` into `mkt_dir/dist/` and write a `marketplace.toml`
/// emitting only `[bundles]` whose member plugins are all present in `plugins`.
pub fn build_temp_marketplace(
    crustcomp: &Path,
    ws: &Path,
    mkt_dir: &Path,
    plugins: &[&str],
    prefer_release: bool,
) -> Result<(), String> {
    let dist_dir = mkt_dir.join("dist");
    fs::create_dir_all(&dist_dir)
        .map_err(|e| format!("create temp dist {}: {e}", dist_dir.display()))?;

    let mut plugins_toml = String::new();
    for name in plugins {
        let plugin_dir = ws.join("plugins").join(name);
        let bin = find_plugin_bin(ws, name, prefer_release)
            .ok_or_else(|| format!("missing compiled plugin binary for {name}"))?;
        let manifest_path = plugin_dir.join("plugin.toml");
        let manifest_raw = fs::read_to_string(&manifest_path)
            .map_err(|e| format!("read {}: {e}", manifest_path.display()))?;
        let manifest = PluginManifest::from_toml_str(&manifest_path, &manifest_raw)
            .map_err(|e| format!("parse {}: {e}", manifest_path.display()))?;

        let archive_rel = format!("dist/{name}-{}.tar.zst", manifest.version);
        let archive_abs = mkt_dir.join(&archive_rel);
        run_cmd(
            crustcomp,
            &[
                "plugin",
                "pack",
                &plugin_dir.to_string_lossy(),
                "--bin",
                &bin.to_string_lossy(),
                "--out",
                &archive_abs.to_string_lossy(),
                "--license",
                &ws.join("LICENSE").to_string_lossy(),
                "--notice",
                &ws.join("NOTICE").to_string_lossy(),
            ],
        )?;
        let bytes = fs::read(&archive_abs)
            .map_err(|e| format!("read archive {}: {e}", archive_abs.display()))?;
        let sha = sha256_hex(&bytes);
        let desc = manifest.description.as_deref().unwrap_or("");
        let deps = format_toml_string_array(&manifest.dependencies);
        plugins_toml.push_str(&format!(
            "\n[[plugins]]\nname = {}\nversion = {}\ndescription = {}\narchive = {}\nsha256 = {}\ncrustcomp_api = {}\nipc_proto = {}\nos = {}\narch = {}\ndependencies = [{deps}]\n",
            format_toml_string(name),
            format_toml_string(&manifest.version),
            format_toml_string(desc),
            format_toml_string(&archive_rel),
            format_toml_string(&sha),
            format_toml_string(&manifest.crustcomp_api),
            format_toml_string(&manifest.ipc_proto),
            format_toml_string(&manifest.os),
            format_toml_string(&manifest.arch),
        ));
    }

    let mut bundles_toml = String::from("\n[bundles]\n");
    if ACQUISITION_PLUGINS.iter().all(|p| plugins.contains(p)) {
        bundles_toml.push_str("acquisition = [\"seedcrust\", \"crustarc\", \"crust-watcher\"]\n");
    }
    if WEBSERVICES_PLUGINS.iter().all(|p| plugins.contains(p)) {
        bundles_toml.push_str("webservices = [\"crust-fdsnws\"]\n");
    }
    if ALL_PLUGINS.iter().all(|p| plugins.contains(p)) {
        bundles_toml.push_str(
            "full = [\"seedcrust\", \"crustarc\", \"crust-watcher\", \"crust-fdsnws\"]\n",
        );
    }

    let catalog = format!(
        "[marketplace]\nname = \"seedcrust\"\ndescription = \"SeedCrust test marketplace\"\n{plugins_toml}{bundles_toml}"
    );
    let mkt_toml = mkt_dir.join("marketplace.toml");
    fs::write(&mkt_toml, catalog).map_err(|e| format!("write {}: {e}", mkt_toml.display()))
}

/// Initialize a `$CRUSTCOMP_ROOT`, write `etc/inventory/*` files (running `inventory sync` when
/// non-empty), register `mkt_dir` as the `seedcrust` Marketplace, and install requested targets.
pub fn init_supervisor_node(
    crustcomp: &Path,
    root: &Path,
    mkt_dir: &Path,
    inventory_files: &[(&str, &str)],
    install_targets: &[&[&str]],
) -> Result<(), String> {
    run_crustcomp(crustcomp, root, &["init"])?;
    if !inventory_files.is_empty() {
        let inv_dir = root.join("etc/inventory");
        fs::create_dir_all(&inv_dir)
            .map_err(|e| format!("create inventory dir {}: {e}", inv_dir.display()))?;
        for (filename, content) in inventory_files {
            let path = inv_dir.join(filename);
            fs::write(&path, content)
                .map_err(|e| format!("write inventory {}: {e}", path.display()))?;
        }
        run_crustcomp(crustcomp, root, &["inventory", "sync"])?;
    }
    let mkt_str = mkt_dir.to_string_lossy().into_owned();
    run_crustcomp(
        crustcomp,
        root,
        &["marketplace", "add", "seedcrust", &mkt_str],
    )?;
    for args in install_targets {
        let mut cmd = vec!["plugin", "install"];
        cmd.extend_from_slice(args);
        run_crustcomp(crustcomp, root, &cmd)?;
    }
    Ok(())
}

/// Build a synthetic StationXML 1.0 payload containing `IU.ANMO`, `XX.TEST`, and optionally `ZZ.EXTRA`.
pub fn stationxml_payload(include_zz_extra: bool) -> String {
    let extra = if include_zz_extra {
        r#"  <Network code="ZZ">
    <Station code="EXTRA">
      <Latitude>-12.5</Latitude>
      <Longitude>130.8</Longitude>
      <Elevation>42.0</Elevation>
      <Site><Name>Extra Reload Station</Name></Site>
      <Channel code="BHZ" locationCode="00">
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
"#
    } else {
        ""
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.0">
  <Network code="IU">
    <Station code="ANMO">
      <Latitude>34.9459</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1850.0</Elevation>
      <Site><Name>Albuquerque, New Mexico, USA</Name></Site>
      <Channel code="BHZ" locationCode="00">
        <Latitude>34.9459</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1850.0</Elevation>
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
  <Network code="XX">
    <Station code="TEST">
      <Latitude>45.0</Latitude>
      <Longitude>10.0</Longitude>
      <Elevation>100.0</Elevation>
      <Site><Name>Test Station</Name></Site>
      <Channel code="BHZ" locationCode="00">
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
{extra}</FDSNStationXML>
"#
    )
}

/// Pack a deterministic 512-byte Steim2 miniSEED v2 record at `2024-06-15T12:00:{secs_offset}Z`.
pub fn make_ms2(
    net: &str,
    sta: &str,
    cha: &str,
    secs_offset: u8,
    tag: i32,
) -> Result<Vec<u8>, String> {
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, secs_offset % 60, 0)
        .map_err(|e| format!("nstime: {e}"))?;
    make_ms2_at(
        net,
        sta,
        "00",
        cha,
        t,
        100.0,
        &[tag, tag + 1, tag + 2, tag + 3],
    )
}

/// Pack a 512-byte Steim2 miniSEED v2 record at an explicit `NsTime` and sample payload.
pub fn make_ms2_at(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    time: NsTime,
    sample_rate: f64,
    samples: &[i32],
) -> Result<Vec<u8>, String> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).map_err(|e| format!("source id: {e}"))?;
    let mut opts = PackOptions::new(sid, time, sample_rate);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    let (mut recs, _) =
        pack_v2(&opts, SampleSlice::I32(samples)).map_err(|e| format!("pack_v2: {e}"))?;
    recs.pop()
        .ok_or_else(|| "pack_v2 produced zero records".to_string())
}

/// Pack a deterministic Steim2 miniSEED v3 record at `2024-06-15T12:00:{secs_offset}Z`.
pub fn make_ms3(sid_str: &str, secs_offset: u8, tag: i32) -> Result<Vec<u8>, String> {
    let sid = SourceId::parse(sid_str).map_err(|e| format!("source id: {e}"))?;
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, secs_offset % 60, 0)
        .map_err(|e| format!("nstime: {e}"))?;
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    let (mut recs, _) = pack_v3(&opts, SampleSlice::I32(&[tag, tag + 10, tag + 20]))
        .map_err(|e| format!("pack_v3: {e}"))?;
    recs.pop()
        .ok_or_else(|| "pack_v3 produced zero records".to_string())
}

/// Write raw miniSEED bytes to a named FIFO pipe, retrying until `seedcrust` opens the reader end.
pub fn write_fifo_record(fifo_path: &Path, bytes: &[u8]) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match OpenOptions::new().write(true).open(fifo_path) {
            Ok(mut f) => {
                f.write_all(bytes)
                    .map_err(|e| format!("write fifo {}: {e}", fifo_path.display()))?;
                f.flush()
                    .map_err(|e| format!("flush fifo {}: {e}", fifo_path.display()))?;
                return Ok(());
            }
            Err(_) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => {
                return Err(format!("failed opening FIFO {}: {e}", fifo_path.display()));
            }
        }
    }
}

/// Collect the contents of `var/log/*` across `log_dirs` for timeout diagnostics.
pub fn collect_supervisor_logs(log_dirs: &[&Path]) -> String {
    let mut logs = String::new();
    for root in log_dirs {
        let log_dir = root.join("var/log");
        if let Ok(entries) = fs::read_dir(&log_dir) {
            for entry in entries.flatten() {
                if let Ok(text) = fs::read_to_string(entry.path()) {
                    logs.push_str(&format!("\n=== {} ===\n{text}", entry.path().display()));
                }
            }
        }
    }
    logs
}

/// Poll `cond` until it returns `true` or `timeout` expires, attaching `var/log/*` contents on timeout.
pub fn wait_until_with_logs<F: FnMut() -> bool>(
    timeout: Duration,
    desc: &str,
    log_dirs: &[&Path],
    mut cond: F,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    let logs = collect_supervisor_logs(log_dirs);
    Err(format!(
        "timed out after {timeout:?} waiting for: {desc}{logs}"
    ))
}

/// Poll `cond` until it returns `true` or `timeout` expires.
pub fn wait_until<F: FnMut() -> bool>(
    timeout: Duration,
    desc: &str,
    cond: F,
) -> Result<(), String> {
    wait_until_with_logs(timeout, desc, &[], cond)
}

/// Query `crustcomp --root <root> status --json` and parse the resulting JSON document.
pub fn status_json(crustcomp: &Path, root: &Path) -> Result<Value, String> {
    let out = run_crustcomp(crustcomp, root, &["status", "--json"])?;
    serde_json::from_slice(&out.stdout).map_err(|e| format!("parse status json: {e}"))
}

/// Wait until `crustcompd` and all `expected_names` plugins report `running`, `healthy`, and
/// `inventory_mapped` with `expected_stations` stations.
pub fn wait_plugins_healthy(
    crustcomp: &Path,
    root: &Path,
    expected_names: &[&str],
    expected_stations: usize,
) -> Result<Value, String> {
    let mut last = Value::Null;
    wait_until_with_logs(
        Duration::from_secs(15),
        "plugins running, healthy, and inventory_mapped",
        &[root],
        || {
            let Ok(st) = status_json(crustcomp, root) else {
                return false;
            };
            last = st;
            if !last["daemon_running"].as_bool().unwrap_or(false) {
                return false;
            }
            let Some(arr) = last["plugins"].as_array() else {
                return false;
            };
            expected_names.iter().all(|name| {
                arr.iter().any(|p| {
                    p["name"].as_str() == Some(*name)
                        && p["state"].as_str() == Some("running")
                        && p["healthy"].as_bool() == Some(true)
                        && p["inventory_mapped"].as_bool() == Some(true)
                        && p["inventory_stations"].as_u64() == Some(expected_stations as u64)
                })
            })
        },
    )?;
    Ok(last)
}

/// Perform a minimal synchronous HTTP/1.1 `GET` request returning `(status_code, body_utf8)`.
pub fn http_get(addr: SocketAddr, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect http {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| format!("set read timeout: {e}"))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write http req: {e}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read http resp: {e}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| "missing HTTP header separator".to_string())?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| "missing HTTP status code".to_string())?;
    Ok((status, body.to_string()))
}

/// Recursively collect all regular file paths under `dir`.
pub fn collect_files_recursive(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_files_recursive(&p, out);
        } else if p.is_file() {
            out.push(p);
        }
    }
}

/// Compute a `sha256:<hex>` credential hash matching `crust-auth` configuration format.
pub fn sha256_password_hash(password: &str) -> String {
    let d = digest(&SHA256, password.as_bytes());
    let mut hex = String::from("sha256:");
    for b in d.as_ref() {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

/// Read `VmRSS` in KiB for `pid` from `/proc/<pid>/status`.
pub fn read_proc_vmrss_kib(pid: u64) -> Result<u64, String> {
    let status = fs::read_to_string(format!("/proc/{pid}/status"))
        .map_err(|e| format!("read /proc/{pid}/status: {e}"))?;
    let line = status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .ok_or_else(|| format!("VmRSS line missing in /proc/{pid}/status"))?;
    let kib_str = line
        .strip_prefix("VmRSS:")
        .map(str::trim)
        .and_then(|rest| rest.split_whitespace().next())
        .ok_or_else(|| format!("malformed VmRSS line: {line}"))?;
    kib_str
        .parse::<u64>()
        .map_err(|e| format!("parse VmRSS KiB '{kib_str}': {e}"))
}

fn is_valid_fdsnws_test_data(dir: &Path) -> bool {
    dir.join("results").is_dir() && dir.join("sds").is_dir()
}

/// Deterministically locate the read-only `SeisComP/main@v7` `apps/fdsnws/test/data` directory.
///
/// - If `SEISCOMP_FDSNWS_TEST_DATA` is explicitly set and non-empty, validates it and fails fast
///   on missing/invalid layout instead of falling through.
/// - Otherwise checks `ws/reference/...`, `<git-common-dir>/../reference/...`, and registered git
///   worktrees of the same repository via `git worktree list --porcelain`.
pub fn find_seiscomp_fdsnws_test_data(ws: &Path) -> Result<Option<PathBuf>, String> {
    if let Some(explicit) = std::env::var_os("SEISCOMP_FDSNWS_TEST_DATA")
        && !explicit.is_empty()
    {
        let p = PathBuf::from(explicit);
        if is_valid_fdsnws_test_data(&p) {
            return Ok(Some(p));
        }
        return Err(format!(
            "SEISCOMP_FDSNWS_TEST_DATA='{}' is missing expected 'results' and 'sds' directories",
            p.display()
        ));
    }

    let rel_suffix = "reference/seiscomp-main/apps/fdsnws/test/data";
    let direct = ws.join(rel_suffix);
    if is_valid_fdsnws_test_data(&direct) {
        return Ok(Some(direct));
    }

    if let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(ws)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        && out.status.success()
    {
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !raw.is_empty() {
            let common = Path::new(&raw);
            let abs_common = if common.is_absolute() {
                common.to_path_buf()
            } else {
                ws.join(common)
            };
            if let Some(repo_root) = abs_common.parent() {
                let cand = repo_root.join(rel_suffix);
                if is_valid_fdsnws_test_data(&cand) {
                    return Ok(Some(cand));
                }
            }
        }
    }

    if let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(ws)
        .args(["worktree", "list", "--porcelain"])
        .output()
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        for line in stdout.lines() {
            if let Some(wt_raw) = line.strip_prefix("worktree ") {
                let cand = Path::new(wt_raw.trim()).join(rel_suffix);
                if is_valid_fdsnws_test_data(&cand) {
                    return Ok(Some(cand));
                }
            }
        }
    }

    Ok(None)
}
