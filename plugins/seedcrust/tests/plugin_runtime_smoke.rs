use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crust_config::{CrustRoot, init_root};
use crust_inventory::sync_inventory;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::{ControlRequest, send_control_request};
use crust_slink_proto::V3Frame;

struct ChildGuard {
    child: Option<Child>,
    root_dir: PathBuf,
}

impl ChildGuard {
    fn new(child: Child, root_dir: PathBuf) -> Self {
        Self {
            child: Some(child),
            root_dir,
        }
    }

    fn wait_exit(&mut self) -> std::process::ExitStatus {
        let child = self.child.as_mut().expect("child process");
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(status)) = child.try_wait() {
                self.child = None;
                return status;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        let status = child.wait().expect("wait killed child");
        self.child = None;
        status
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.root_dir);
    }
}

fn make_temp_root() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let short_tag = format!("sc-{}-{:x}", std::process::id(), nanos & 0xffff_ffff);
    let base = std::env::temp_dir();
    let candidate = base.join(&short_tag);
    // Unix domain socket paths are limited to ~104-108 bytes (`sun_path`).
    let root = if candidate
        .join("var/run/seedcrust.sock")
        .to_string_lossy()
        .len()
        > 96
    {
        PathBuf::from("/tmp").join(&short_tag)
    } else {
        candidate
    };
    let crust_root = CrustRoot::from_path(&root).unwrap();
    init_root(&crust_root).unwrap();
    root
}

fn pick_unused_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn write_ms2(path: &std::path::Path, net: &str, sta: &str, tag: i32) {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 8, 1, 0, 0, tag as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    let rec = pack_v2(&opts, SampleSlice::I32(&[tag, tag + 1, tag + 2]))
        .unwrap()
        .0
        .pop()
        .unwrap();
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    f.write_all(&rec).unwrap();
}

#[test]
fn plugin_runtime_scope_unassign_live_revocation_and_shutdown_smoke() {
    let root_dir = make_temp_root();
    let root = CrustRoot::from_path(&root_dir).unwrap();

    // Populate inventory with IU.ANMO and GE.APE.
    let stationxml = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.1">
  <Source>TEST</Source>
  <Created>2026-01-01T00:00:00Z</Created>
  <Network code="IU">
    <Station code="ANMO">
      <Latitude>34.9</Latitude>
      <Longitude>-106.4</Longitude>
      <Elevation>1820.0</Elevation>
    </Station>
  </Network>
  <Network code="GE">
    <Station code="APE">
      <Latitude>37.0</Latitude>
      <Longitude>25.5</Longitude>
      <Elevation>620.0</Elevation>
    </Station>
  </Network>
</FDSNStationXML>"#;
    fs::write(root.inventory_dir().join("inv.xml"), stationxml).unwrap();
    sync_inventory(&root).unwrap();

    let scan_dir = root_dir.join("mseed_spool");
    fs::create_dir_all(&scan_dir).unwrap();
    let anmo_file = scan_dir.join("iu_anmo.mseed");
    let ape_file = scan_dir.join("ge_ape.mseed");
    write_ms2(&anmo_file, "IU", "ANMO", 1);
    write_ms2(&ape_file, "GE", "APE", 2);

    let sl_port = pick_unused_port();
    let plugin_cfg = format!(
        r#"[server]
bind_addr = "127.0.0.1"
port = {sl_port}
single_station = "IU_ANMO"

[ringbuffer]
size_bytes = 65536

[shm]
enabled = true

[[drivers.mseedscan]]
name = "scan"
enabled = true
dirs = ["{}"]
scan_interval_ms = 50
"#,
        scan_dir.display()
    );
    fs::write(root.plugin_override_path("seedcrust"), plugin_cfg).unwrap();

    let sock_path = root.var_run_dir().join("seedcrust.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_seedcrust"))
        .env("CRUSTCOMP_ROOT", &root_dir)
        .env("CRUSTCOMP_PLUGIN_NAME", "seedcrust")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard::new(child, root_dir.clone());

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !sock_path.exists() {
        if let Some(ch) = guard.child.as_mut()
            && let Ok(Some(st)) = ch.try_wait()
        {
            panic!("seedcrust exited prematurely with {st}");
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(sock_path.exists(), "control socket did not appear");

    // 1. Ping & Health & VisibleStations
    let ping = send_control_request(&sock_path, "test", &ControlRequest::Ping).unwrap();
    assert!(ping.ok);
    let vis = send_control_request(&sock_path, "test", &ControlRequest::VisibleStations).unwrap();
    assert_eq!(vis.visible_stations, vec!["GE.APE", "IU.ANMO"]);

    // Wait briefly for mseedscan to ingest the 2 initial packets.
    thread::sleep(Duration::from_millis(250));

    // 2. Open a multi-station v4 streaming session subscribed to `*` before SetScope(["net:IU"]),
    // then apply SetScope(["net:IU"]) -> GE.APE must disappear from CAT, INFO, STATION, AND live stream!
    let mut multi_sl = TcpStream::connect(("127.0.0.1", sl_port)).unwrap();
    multi_sl
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    multi_sl
        .write_all(b"SLPROTO 4.0\r\nSTATION *\r\nDATA\r\nEND\r\n")
        .unwrap();
    // Wait: std::net::TcpStream is sync! Read 3 OK\r\n replies (SLPROTO, STATION, DATA; END is unacknowledged).
    let mut ok_buf = [0u8; 64];
    let mut ok_read = 0usize;
    while ok_read < 12 {
        let k = multi_sl.read(&mut ok_buf[ok_read..]).unwrap();
        assert!(k > 0);
        ok_read += k;
    }

    let scoped = send_control_request(
        &sock_path,
        "test",
        &ControlRequest::SetScope {
            rules: vec!["net:IU".into()],
        },
    )
    .unwrap();
    assert!(scoped.ok);
    assert_eq!(scoped.visible_stations, vec!["IU.ANMO"]);

    // Append new packets for BOTH GE.APE (revoked!) and IU.ANMO (still visible!).
    write_ms2(&ape_file, "GE", "APE", 20);
    write_ms2(&anmo_file, "IU", "ANMO", 21);

    let mut v4_pkt_buf = [0u8; 1024];
    let n = multi_sl.read(&mut v4_pkt_buf).unwrap();
    assert!(n > 0);
    let (frame, _) = crust_slink_proto::V4Frame::try_decode(&v4_pkt_buf[..n])
        .unwrap()
        .unwrap();
    match frame {
        crust_slink_proto::V4Frame::Packet { station_id, .. } => {
            assert_eq!(
                station_id, "IU_ANMO",
                "revoked GE_APE leaked into live stream"
            );
        }
        other => panic!("expected IU_ANMO v4 packet, got {other:?}"),
    }
    drop(multi_sl);

    {
        let mut sl = TcpStream::connect(("127.0.0.1", sl_port)).unwrap();
        sl.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        sl.write_all(b"CAT\r\n").unwrap();
        let mut buf = [0u8; 1024];
        let mut cat_data = Vec::new();
        loop {
            let n = sl.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            cat_data.extend_from_slice(&buf[..n]);
            if cat_data.ends_with(b"END") {
                break;
            }
        }
        let cat_str = String::from_utf8_lossy(&cat_data);
        assert!(cat_str.contains("IU ANMO"), "missing IU ANMO in {cat_str}");
        assert!(!cat_str.contains("APE"), "GE APE leaked in CAT: {cat_str}");

        // Requesting hidden station GE_APE must be rejected with ERROR!
        sl.write_all(b"STATION APE GE\r\n").unwrap();
        let n = sl.read(&mut buf).unwrap();
        let reply = String::from_utf8_lossy(&buf[..n]);
        assert!(reply.starts_with("ERROR"), "expected ERROR, got {reply}");
    }

    // 3. Open a single-station v3 streaming session for IU_ANMO, then UnassignStations(["IU.ANMO"]):
    // the sole-station session must close immediately without delivering post-revocation packets!
    let mut uni_sl = TcpStream::connect(("127.0.0.1", sl_port)).unwrap();
    uni_sl
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    uni_sl.write_all(b"DATA 000001\r\n").unwrap();
    // Drain the two already-ingested IU.ANMO packets (from initial startup and step 2).
    for _ in 0..2 {
        let mut pkt_buf = vec![0u8; 520];
        uni_sl.read_exact(&mut pkt_buf).unwrap();
        assert!(matches!(
            V3Frame::try_decode(&pkt_buf).unwrap().unwrap().0,
            V3Frame::Data { .. }
        ));
    }

    // Unassign IU.ANMO at generation 1 -> single-station session must be closed!
    let unassign = send_control_request(
        &sock_path,
        "test",
        &ControlRequest::UnassignStations {
            generation: 1,
            stations: vec!["IU.ANMO".into()],
        },
    )
    .unwrap();
    assert!(unassign.ok);
    assert!(unassign.visible_stations.is_empty());

    // Append a new packet for IU.ANMO after revocation; the closed session must yield EOF (0), not data!
    write_ms2(&anmo_file, "IU", "ANMO", 10);
    let mut eof_buf = [0u8; 64];
    let eof_n = uni_sl.read(&mut eof_buf).unwrap();
    assert_eq!(eof_n, 0, "revoked single-station session must close");

    // 4. Reload & graceful Shutdown
    let reload = send_control_request(&sock_path, "test", &ControlRequest::Reload).unwrap();
    assert!(reload.ok);

    let sd = send_control_request(&sock_path, "test", &ControlRequest::Shutdown).unwrap();
    assert!(sd.ok);
    let status = guard.wait_exit();
    assert!(status.success(), "seedcrust exit status: {status}");
}

#[test]
fn auth_failure_logs_peer_address() {
    let root_dir = make_temp_root();
    let root = CrustRoot::from_path(&root_dir).unwrap();
    let sl_port = pick_unused_port();
    let plugin_cfg = format!(
        "[server]\nbind_addr = \"127.0.0.1\"\nport = {sl_port}\nauth_failure_delay_ms = 0\n\n\
         [ringbuffer]\nsize_bytes = 65536\n"
    );
    fs::write(root.plugin_override_path("seedcrust"), plugin_cfg).unwrap();

    let sock_path = root.var_run_dir().join("seedcrust.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_seedcrust"))
        .env("CRUSTCOMP_ROOT", &root_dir)
        .env("CRUSTCOMP_PLUGIN_NAME", "seedcrust")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard::new(child, root_dir.clone());
    let mut stderr = guard.child.as_mut().unwrap().stderr.take().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !sock_path.exists() {
        thread::sleep(Duration::from_millis(20));
    }

    let mut sl = TcpStream::connect(("127.0.0.1", sl_port)).unwrap();
    sl.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let peer = sl.local_addr().unwrap().to_string();
    let read_line = |sl: &mut TcpStream| {
        let mut line = Vec::new();
        let mut byte = [0u8; 1];
        while !line.ends_with(b"\n") {
            sl.read_exact(&mut byte).unwrap();
            line.push(byte[0]);
        }
        String::from_utf8(line).unwrap()
    };
    // AUTH is a v4 command: v3 rejects it in the parser, before any verification.
    sl.write_all(b"SLPROTO 4.0\r\n").unwrap();
    assert_eq!(read_line(&mut sl), "OK\r\n");
    for _ in 0..2 {
        sl.write_all(b"AUTH USERPASS leaky-user leaky-secret\r\n")
            .unwrap();
        assert_eq!(read_line(&mut sl), "ERROR AUTH invalid credentials\r\n");
    }
    drop(sl);

    let sd = send_control_request(&sock_path, "test", &ControlRequest::Shutdown).unwrap();
    assert!(sd.ok);
    assert!(guard.wait_exit().success());
    let mut log = String::new();
    stderr.read_to_string(&mut log).unwrap();

    let warns: Vec<&str> = log.lines().filter(|l| l.contains("AUTH failed")).collect();
    assert_eq!(warns.len(), 2, "one WARN per rejection: {log}");
    for warn in warns {
        assert!(
            warn.contains("\"level\":\"WARN\"") && warn.contains(&peer),
            "{warn}"
        );
        assert!(!warn.contains("leaky"), "credentials logged: {warn}");
    }
}
