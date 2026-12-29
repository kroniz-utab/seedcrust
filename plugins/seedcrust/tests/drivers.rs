use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3};
use crust_recordstream::StateFile;
use crust_slink_proto::chunk_v3_info_xml;
use seedcrust::SeedcrustService;
use seedcrust::config::{
    ChainDriverConfig, LegacyPipeDriverConfig, MseedFifoDriverConfig, MseedScanDriverConfig,
    SeedcrustConfig,
};
use seedcrust::drivers::Driver;
use seedcrust::drivers::chain::ChainDriver;
use seedcrust::drivers::health::DriverStatus;
use seedcrust::drivers::legacy_pipe::{
    LegacyPipeDriver, PLUGIN_FD, PLUGIN_HEADER_SIZE, PluginPacketHeader, PluginPacketType,
};
use seedcrust::drivers::mseedscan::MseedScanDriver;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

static FD_LOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

fn make_ms2(net: &str, sta: &str, cha: &str, tag: i32) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 7, 1, 0, 0, tag as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[tag, tag + 1, tag + 2]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn make_ms3(sid_str: &str, tag: i32) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 7, 1, 0, 0, tag as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[tag, tag + 10]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

async fn wait_for_ring_len(svc: &SeedcrustService, expected: usize) {
    let mut rx = svc.pipeline.subscribe_seq();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if svc.ring.read().unwrap().len() >= expected {
            return;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!rem.is_zero(), "timed out waiting for {expected} records");
        let _ = tokio::time::timeout(rem, rx.changed()).await;
    }
}

#[tokio::test]
async fn mseedscan_driver_ingests_recursive_v2_v3_and_persists_state() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let scan_dir = dir.path().join("spool");
    let sub_dir = scan_dir.join("IU/ANMO");
    fs::create_dir_all(&sub_dir).unwrap();

    // Valid v2 + v3 files, non-miniSEED file, and broken symlink.
    let f_v2 = sub_dir.join("anmo.mseed");
    let f_v3 = sub_dir.join("anmo3.mseed3");
    let f_junk = sub_dir.join("README.txt");
    fs::write(&f_v2, make_ms2("IU", "ANMO", "BHZ", 1)).unwrap();
    fs::write(&f_v3, make_ms3("FDSN:IU_ANMO_00_B_H_N", 2)).unwrap();
    fs::write(&f_junk, b"not miniseed content here\n").unwrap();
    let _ = symlink("/nonexistent/target/file", sub_dir.join("broken.lnk"));

    let state_file = dir.path().join("mseedscan.state");

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    cfg.drivers.mseedscan.push(MseedScanDriverConfig {
        name: "scan1".into(),
        enabled: true,
        dirs: vec![scan_dir.to_string_lossy().into_owned()],
        max_recursion: 4,
        scan_interval_ms: 50,
        state_file: state_file.to_string_lossy().into_owned(),
        state_save_interval_secs: 1,
        file_reject: "*.txt".into(),
        ..Default::default()
    });

    let svc = SeedcrustService::start(cfg.clone(), &root, None)
        .await
        .unwrap();
    wait_for_ring_len(&svc, 2).await;

    // Append another record to existing file while running.
    let mut f = OpenOptions::new().append(true).open(&f_v2).unwrap();
    f.write_all(&make_ms2("IU", "ANMO", "BHZ", 3)).unwrap();
    f.flush().unwrap();
    wait_for_ring_len(&svc, 3).await;

    svc.shutdown().await;
    assert!(state_file.exists());

    // Restart with same statefile and fresh ring: should NOT re-ingest the already-scanned 3 records.
    let mut cfg2 = cfg;
    cfg2.ringbuffer.path = dir.path().join("ring2.bin").to_string_lossy().into_owned();
    let svc2 = SeedcrustService::start(cfg2, &root, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(svc2.ring.read().unwrap().len(), 0);

    // Appending a 4th record ingests ONLY record #4.
    let mut f = OpenOptions::new().append(true).open(&f_v2).unwrap();
    f.write_all(&make_ms2("IU", "ANMO", "BHZ", 4)).unwrap();
    f.flush().unwrap();
    wait_for_ring_len(&svc2, 1).await;
    svc2.shutdown().await;
}

#[tokio::test]
async fn mseedfifo_driver_reads_v2_v3_and_survives_writer_eof() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let fifo_path = dir.path().join("ingest.fifo");
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    cfg.drivers.mseedfifo.push(MseedFifoDriverConfig {
        quiet_warn_secs: 0,
        name: "fifo1".into(),
        enabled: true,
        fifo_path: fifo_path.to_string_lossy().into_owned(),
        create_fifo: true,
        reopen_on_eof: true,
    });

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    assert!(fifo_path.exists());

    // Writer #1 writes v2 record and closes FIFO (EOF).
    {
        let mut w = OpenOptions::new().write(true).open(&fifo_path).unwrap();
        w.write_all(&make_ms2("GE", "APE", "BHZ", 1)).unwrap();
        w.flush().unwrap();
    }
    wait_for_ring_len(&svc, 1).await;

    // Writer #2 opens FIFO after EOF and writes v3 record.
    {
        let mut w = OpenOptions::new().write(true).open(&fifo_path).unwrap();
        w.write_all(&make_ms3("FDSN:GE_APE_00_B_H_N", 2)).unwrap();
        w.flush().unwrap();
    }
    wait_for_ring_len(&svc, 2).await;

    // Shutdown cleanly even with no writer open.
    svc.shutdown().await;
}

#[tokio::test]
async fn chain_driver_cascades_from_upstream_seedcrust_with_statefile() {
    let _fd_guard = FD_LOCK.read().await;
    let up_dir = TempDir::new().unwrap();
    let up_root = crust_config::CrustRoot::from_path(up_dir.path()).unwrap();
    crust_config::init_root(&up_root).unwrap();

    let mut up_cfg = SeedcrustConfig::default();
    up_cfg.server.bind_addr = "127.0.0.1".to_string();
    up_cfg.server.port = 0;
    up_cfg.ringbuffer.size_bytes = 64 * 1024;
    up_cfg.shm.enabled = false;

    let up_svc = SeedcrustService::start(up_cfg, &up_root, None)
        .await
        .unwrap();
    up_svc
        .pipeline
        .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", 1))
        .unwrap();

    let down_dir = TempDir::new().unwrap();
    let down_root = crust_config::CrustRoot::from_path(down_dir.path()).unwrap();
    crust_config::init_root(&down_root).unwrap();
    let state_file = down_dir.path().join("chain.state");

    let mut down_cfg = SeedcrustConfig::default();
    down_cfg.server.bind_addr = "127.0.0.1".to_string();
    down_cfg.server.port = 0;
    down_cfg.ringbuffer.size_bytes = 64 * 1024;
    down_cfg.shm.enabled = false;
    down_cfg.drivers.chain.push(ChainDriverConfig {
        name: "up1".into(),
        enabled: true,
        endpoint: format!("slink://127.0.0.1:{}", up_svc.tcp_addr.port()),
        stations: vec!["XX_UP:00_B_H_Z".into()],
        state_file: state_file.to_string_lossy().into_owned(),
        state_format: "v2".into(),
        backoff_initial_ms: 50,
        backoff_max_ms: 200,
        ..Default::default()
    });

    let down_svc = SeedcrustService::start(down_cfg, &down_root, None)
        .await
        .unwrap();

    // Upstream ingests live packet after downstream connects.
    tokio::time::sleep(Duration::from_millis(100)).await;
    up_svc
        .pipeline
        .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", 2))
        .unwrap();

    wait_for_ring_len(&down_svc, 1).await;
    down_svc.shutdown().await;
    up_svc.shutdown().await;
    assert!(state_file.exists());
}

fn build_ms3_with_seq(sid_str: &str, tag: i32) -> Vec<u8> {
    make_ms3(sid_str, tag)
}

/// SeedLink v3 server that refuses every `STATION`; records each connection's instant.
async fn spawn_rejecting_seedlink() -> (u16, Arc<std::sync::Mutex<Vec<Instant>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let attempts: Arc<std::sync::Mutex<Vec<Instant>>> = Arc::default();
    let log = Arc::clone(&attempts);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            log.lock().unwrap().push(Instant::now());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    while let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
                        let line: Vec<u8> = buf.drain(..pos + 2).collect();
                        let line = String::from_utf8_lossy(&line);
                        let reply = if line.starts_with("HELLO") {
                            "SeedLink v3.3 (mock)\r\nmock\r\n"
                        } else if line.starts_with("STATION") {
                            "ERROR\r\n"
                        } else {
                            "OK\r\n"
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    (port, attempts)
}

#[tokio::test]
async fn chain_driver_backs_off_exponentially_when_no_station_is_accepted() {
    let (port, attempts) = spawn_rejecting_seedlink().await;
    let cfg = ChainDriverConfig {
        name: "rejected".into(),
        enabled: true,
        endpoint: format!("slink://127.0.0.1:{port}"),
        protocol: "v3".into(),
        stations: vec!["IA_BAD".into()],
        backoff_initial_ms: 50,
        backoff_max_ms: 2000,
        ..Default::default()
    };
    let mut driver = ChainDriver::new(cfg);
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    driver.start(tx).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    driver.stop().await.unwrap();

    let times = attempts.lock().unwrap().clone();
    let gaps: Vec<Duration> = times.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        gaps.first()
            .is_some_and(|g| *g < Duration::from_millis(300)),
        "first retry should use the configured initial backoff, not a fixed sleep: {gaps:?}"
    );
    assert!(
        gaps.iter().any(|g| *g >= Duration::from_millis(400)),
        "no exponential growth: {gaps:?}"
    );
}

/// One connection to [`spawn_ending_seedlink`]: when it came and which `DATA` it sent.
struct EndingConn {
    at: Instant,
    data_cmd: String,
}

/// SeedLink v3 server for `XX_UP` that sends the records of its n-th connection, then `END`, and
/// closes. The connection after the last entry of `per_conn` stays open.
async fn spawn_ending_seedlink(
    per_conn: Vec<std::ops::RangeInclusive<i32>>,
) -> (u16, Arc<std::sync::Mutex<Vec<EndingConn>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns: Arc<std::sync::Mutex<Vec<EndingConn>>> = Arc::default();
    let log = Arc::clone(&conns);
    tokio::spawn(async move {
        let mut open = Vec::new();
        let mut scripts = per_conn.into_iter();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let at = Instant::now();
            let mut socket = tokio::io::BufReader::new(socket);
            // Port scanners on a developer machine must not use up a scripted connection.
            let mut hello = String::new();
            if socket.read_line(&mut hello).await.is_err() || !hello.starts_with("HELLO") {
                continue;
            }
            socket
                .write_all(b"SeedLink v3.3 (mock)\r\nmock\r\n")
                .await
                .unwrap();
            let mut data_cmd = String::new();
            loop {
                let mut line = String::new();
                if socket.read_line(&mut line).await.unwrap() == 0 {
                    break;
                }
                let reply = match line.trim_end() {
                    "END" => break,
                    l => {
                        if l.starts_with("DATA") {
                            data_cmd = l.to_string();
                        }
                        "OK\r\n"
                    }
                };
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            log.lock().unwrap().push(EndingConn { at, data_cmd });
            let Some(tags) = scripts.next() else {
                open.push(socket);
                continue;
            };
            for tag in tags {
                let mut frame = format!("SL{tag:06X}").into_bytes();
                frame.extend(make_ms2("XX", "UP", "BHZ", tag));
                socket.write_all(&frame).await.unwrap();
            }
            socket.write_all(b"END").await.unwrap();
        }
    });
    (port, conns)
}

fn ending_chain_config(port: u16) -> ChainDriverConfig {
    ChainDriverConfig {
        name: "ending".into(),
        enabled: true,
        endpoint: format!("slink://127.0.0.1:{port}"),
        protocol: "v3".into(),
        stations: vec!["XX_UP".into()],
        backoff_initial_ms: 50,
        backoff_max_ms: 2000,
        ..Default::default()
    }
}

/// #162: `END` used to end the driver task silently. No `state_file`, so the resume position must
/// come from memory.
#[tokio::test]
async fn chain_driver_reconnects_after_end_without_gap_or_duplicate() {
    let (port, conns) = spawn_ending_seedlink(vec![1..=3, 4..=5]).await;
    let mut driver = ChainDriver::new(ending_chain_config(port));
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    driver.start(tx).await.unwrap();

    for tag in 1..=5 {
        let pkt = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("record {tag} never arrived"))
            .expect("driver task ended");
        assert_eq!(pkt.raw_mseed, make_ms2("XX", "UP", "BHZ", tag));
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while conns.lock().unwrap().len() < 3 {
        assert!(Instant::now() < deadline, "no reconnect after second END");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(driver.is_running());
    tokio::time::timeout(Duration::from_secs(2), driver.stop())
        .await
        .expect("stop hung")
        .unwrap();
    assert!(rx.recv().await.is_none(), "unexpected extra record");

    let resumed: Vec<String> = conns
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.data_cmd.split(' ').take(2).collect::<Vec<_>>().join(" "))
        .collect();
    assert_eq!(resumed, ["DATA", "DATA 000004", "DATA 000006"]);
}

/// Opens the read end of `fifo` without blocking, so a writer blocked in `File::create` goes on.
fn release_fifo(fifo: &std::path::Path) -> Option<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(fifo)
        .ok()
}

/// A chain driver whose first periodic save blocks, because `<state>.tmp` is a FIFO with no
/// reader. Records 1..=3 are received after the save started; returns the wall time that took.
/// A std thread frees the FIFO after 2 s, so a blocked runtime fails the caller's assertion
/// instead of hanging.
async fn chain_with_blocked_periodic_save(
    dir: &std::path::Path,
) -> (ChainDriver, std::path::PathBuf, Duration) {
    let state = dir.join("chain.state");
    let fifo = dir.join("chain.state.tmp");
    let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: `c_fifo` is a valid NUL-terminated path passed to POSIX `mkfifo`.
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);

    #[allow(clippy::single_range_in_vec_init)]
    let (port, _conns) = spawn_ending_seedlink(vec![1..=3]).await;
    let mut cfg = ending_chain_config(port);
    cfg.state_file = state.to_str().unwrap().to_string();
    // Large, so that advancing the clock does not time out the upstream read.
    cfg.io_timeout_secs = 3600;
    let mut driver = ChainDriver::new(cfg);
    // Capacity 1: the driver stays at record 2 until the test reads, so the clock can move first.
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    driver.start(tx).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let safety_fifo = fifo.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(2));
        let _reader = release_fifo(&safety_fifo);
        std::thread::sleep(Duration::from_secs(3));
    });
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let started = Instant::now();
    for tag in 1..=3 {
        let pkt = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("record {tag} never arrived"))
            .expect("driver task ended");
        assert_eq!(pkt.raw_mseed, make_ms2("XX", "UP", "BHZ", tag));
    }
    let elapsed = started.elapsed();
    (driver, fifo, elapsed)
}

/// #168: a slow State File write must not stall the async worker, nor the records behind it.
#[tokio::test]
async fn chain_driver_slow_periodic_save_does_not_block_records() {
    let dir = TempDir::new().unwrap();
    let (mut driver, fifo, elapsed) = chain_with_blocked_periodic_save(dir.path()).await;
    let _reader = release_fifo(&fifo);
    tokio::time::timeout(Duration::from_secs(5), driver.stop())
        .await
        .expect("stop hung")
        .unwrap();
    assert!(
        elapsed < Duration::from_secs(1),
        "records stalled behind the save: {elapsed:?}"
    );
}

/// #168: the final write after stop/END waits for the running save and carries the last position.
#[tokio::test]
async fn chain_driver_final_save_follows_a_blocked_save() {
    let dir = TempDir::new().unwrap();
    let (mut driver, fifo, elapsed) = chain_with_blocked_periodic_save(dir.path()).await;
    assert!(
        elapsed < Duration::from_secs(1),
        "records stalled behind the save: {elapsed:?}"
    );
    // Stop first; the blocked save is freed only afterwards.
    let free_later = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        release_fifo(&fifo)
    };
    let (stopped, _reader) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), driver.stop()),
        free_later
    );
    stopped.expect("stop hung").unwrap();

    let (state, _) = StateFile::load(dir.path().join("chain.state"))
        .unwrap()
        .expect("no final State File");
    let seqs: Vec<_> = state.entries.iter().map(|e| e.sequence).collect();
    assert_eq!(seqs, [Some(3)]);
}

#[tokio::test]
async fn chain_driver_backs_off_when_upstream_keeps_sending_end() {
    #[allow(clippy::reversed_empty_ranges)]
    let (port, conns) = spawn_ending_seedlink(vec![1..=0; 100]).await;
    let mut driver = ChainDriver::new(ending_chain_config(port));
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    driver.start(tx).await.unwrap();
    // The 800 ms delay runs from about 750 ms to 1550 ms: stop must not wait for its end.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let stopping = Instant::now();
    driver.stop().await.unwrap();
    assert!(stopping.elapsed() < Duration::from_millis(300));

    let times: Vec<Instant> = conns.lock().unwrap().iter().map(|c| c.at).collect();
    let gaps: Vec<Duration> = times.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        gaps.iter().any(|g| *g >= Duration::from_millis(400)),
        "no exponential growth: {gaps:?}"
    );
}

#[tokio::test]
async fn chain_driver_resets_the_end_backoff_after_a_record() {
    let (port, conns) = spawn_ending_seedlink(vec![1..=1, 2..=2, 3..=3, 4..=4, 5..=5, 6..=6]).await;
    let mut driver = ChainDriver::new(ending_chain_config(port));
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    driver.start(tx).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while conns.lock().unwrap().len() < 7 {
        assert!(Instant::now() < deadline, "driver stopped reconnecting");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    driver.stop().await.unwrap();

    // Every delay is 50 ms; without the reset the sixth would be 1600 ms.
    let conns = conns.lock().unwrap();
    let last_gap = conns[6].at - conns[5].at;
    assert!(last_gap < Duration::from_millis(800), "{last_gap:?}");
}

/// `log_structured` writes to the process stdout, so the reconnect test runs in a child process.
#[test]
fn chain_driver_warns_with_its_name_on_every_end() {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "chain_driver_reconnects_after_end_without_gap_or_duplicate",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let warnings = stdout
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("'ending'") && l.contains("END"))
        .count();
    assert_eq!(warnings, 2, "{stdout}");
}

/// Stdout of this test binary running only `test`: `log_structured` writes to the process stdout.
fn run_in_child(test: &str) -> String {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// SeedLink v4 server whose `AUTH` error echoes the password, like a careless real one.
async fn spawn_echoing_auth_seedlink(password: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (rd, mut wr) = socket.into_split();
                let mut lines = tokio::io::BufReader::new(rd).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let reply = if line.starts_with("HELLO") {
                        crust_slink_proto::HelloResponse {
                            software: "SeedLink mock".into(),
                            organization: "Test".into(),
                            capabilities: vec!["SLPROTO:4.0".into()],
                        }
                        .to_wire()
                    } else if line.starts_with("AUTH") {
                        format!("ERROR AUTH bad login, password was {password}\r\n")
                    } else {
                        "OK\r\n".to_string()
                    };
                    if wr.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    port
}

/// Child of [`chain_connect_errors_log_one_warning_and_never_the_password`].
#[tokio::test]
async fn child_chain_echoing_auth_error() {
    let port = spawn_echoing_auth_seedlink("hunter2").await;
    let mut driver = ChainDriver::new(ChainDriverConfig {
        auth_user: "u".into(),
        auth_password: "hunter2".into(),
        protocol: "v4".into(),
        ..ending_chain_config(port)
    });
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    driver.start(tx).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let health = driver.health();
    driver.stop().await.unwrap();
    let err = health.last_error.expect("no last error");
    assert!(err.contains("password was ***"), "{err}");
}

#[test]
fn chain_connect_errors_log_one_warning_and_never_the_password() {
    let stdout = run_in_child("child_chain_echoing_auth_error");
    let warnings = stdout
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("connect error"))
        .count();
    assert_eq!(warnings, 1, "{stdout}");
    assert!(!stdout.contains("hunter2"), "{stdout}");
}

/// SeedLink v3 server for `XX_UP` that drops its first connection after the handshake. The second
/// says nothing for 4 s, then sends a record every 200 ms.
async fn spawn_dropping_then_silent_seedlink() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut dropped = false;
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = tokio::io::BufReader::new(socket);
            let mut line = String::new();
            while socket.read_line(&mut line).await.unwrap_or(0) > 0 && line != "END\r\n" {
                let reply: &[u8] = match line.as_str() {
                    "HELLO\r\n" => b"SeedLink v3.3 (mock)\r\nmock\r\n",
                    _ => b"OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
                line.clear();
            }
            // An empty line is a port scanner, not the Driver.
            if line.is_empty() || !std::mem::replace(&mut dropped, true) {
                continue;
            }
            tokio::time::sleep(Duration::from_secs(4)).await;
            for tag in 1.. {
                let mut frame = format!("SL{tag:06X}").into_bytes();
                frame.extend(make_ms2("XX", "UP", "BHZ", tag));
                if socket.write_all(&frame).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    });
    port
}

async fn wait_for_status(
    svc: &SeedcrustService,
    what: &str,
    ok: impl Fn(&DriverStatus) -> bool,
) -> DriverStatus {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let found = svc.driver_status.read().unwrap().first().cloned();
        if let Some(status) = found.filter(|s| ok(s)) {
            return status;
        }
        assert!(Instant::now() < deadline, "driver never {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Child of [`a_silent_upstream_warns_once_and_its_recovery_is_logged`].
#[tokio::test]
async fn child_silent_upstream() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let port = spawn_dropping_then_silent_seedlink().await;
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    cfg.drivers.chain.push(ChainDriverConfig {
        quiet_warn_secs: 1,
        ..ending_chain_config(port)
    });
    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    let quiet = wait_for_status(&svc, "went quiet", |s| s.problem.is_some()).await;
    assert!(quiet.running && quiet.last_record.is_none(), "{quiet:?}");
    let back = wait_for_status(&svc, "recovered", |s| {
        s.last_record.is_some() && s.problem.is_none()
    })
    .await;
    assert_eq!(back.reconnects, 1, "{back:?}");
    assert!(
        back.last_error.is_some(),
        "the dropped connection: {back:?}"
    );
    svc.shutdown().await;
}

#[test]
fn a_silent_upstream_warns_once_and_its_recovery_is_logged() {
    let stdout = run_in_child("child_silent_upstream");
    let count = |level: &str, text: &str| {
        stdout
            .lines()
            .filter(|l| l.contains(level) && l.contains("driver 'ending'") && l.contains(text))
            .count()
    };
    assert_eq!(count("WARN", "no record"), 1, "{stdout}");
    assert_eq!(count("INFO", "recovered"), 1, "{stdout}");
}

#[tokio::test]
async fn legacy_pipe_driver_ingests_fd63_mseed_log_and_rejects_raw_cleanly() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    // Prepare a binary payload file representing fd 63 wire frames (RawDataTime, Log, MSEED).
    let payload_path = dir.path().join("fd63_stream.bin");
    let mut wire = Vec::new();

    // 1. PluginRawDataTimePacket (type 8) with 2 int32 samples (8 payload bytes) -> unsupported in v0.1, must drain cleanly.
    let raw_hdr = PluginPacketHeader {
        packtype: PluginPacketType::RawDataTime as i32,
        station: "XX.RAW".into(),
        channel: "BHZ".into(),
        year: 2024,
        yday: 1,
        hour: 0,
        minute: 0,
        second: 0,
        usec: 0,
        usec_correction: 0,
        timing_quality: 100,
        data_size: 2,
    };
    wire.extend_from_slice(&raw_hdr.encode());
    wire.extend_from_slice(&42i32.to_ne_bytes());
    wire.extend_from_slice(&43i32.to_ne_bytes());

    // 2. PluginLogPacket (type 12)
    let log_msg = b"plugin initialized\r\n";
    let log_hdr = PluginPacketHeader {
        packtype: PluginPacketType::Log as i32,
        station: "XX.LEG".into(),
        channel: String::new(),
        year: 2024,
        yday: 1,
        hour: 0,
        minute: 0,
        second: 1,
        usec: 0,
        usec_correction: 0,
        timing_quality: 0,
        data_size: log_msg.len() as i32,
    };
    wire.extend_from_slice(&log_hdr.encode());
    wire.extend_from_slice(log_msg);

    // 3. PluginMSEEDPacket (type 13, 512B)
    let ms2 = make_ms2("XX", "LEG", "BHZ", 7);
    assert_eq!(PLUGIN_HEADER_SIZE, 60);
    let ms_hdr = PluginPacketHeader {
        packtype: PluginPacketType::Mseed as i32,
        station: "XX.LEG".into(),
        channel: String::new(),
        year: 0,
        yday: 0,
        hour: 0,
        minute: 0,
        second: 0,
        usec: 0,
        usec_correction: 0,
        timing_quality: 0,
        data_size: ms2.len() as i32,
    };
    wire.extend_from_slice(&ms_hdr.encode());
    wire.extend_from_slice(&ms2);
    fs::write(&payload_path, &wire).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    cfg.drivers.legacy_pipe.push(LegacyPipeDriverConfig {
        quiet_warn_secs: 0,
        name: "leg1".into(),
        enabled: true,
        command: "/bin/bash".into(),
        args: vec![
            "-c".into(),
            format!("cat '{}' >&63 && sleep 5", payload_path.display()),
        ],
        append_plugin_name: false,
        restart_delay_ms: 200,
        shutdown_timeout_ms: 500,
    });

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    wait_for_ring_len(&svc, 1).await;
    {
        let rb = svc.ring.read().unwrap();
        assert_eq!(rb.len(), 1);
        assert!(rb.station_stats().contains_key("XX_LEG"));
        assert!(!rb.station_stats().contains_key("XX_RAW"));
    }
    svc.shutdown().await;
}

#[tokio::test]
async fn chain_driver_restart_recovers_downtime_backfill_from_statefile() {
    let _fd_guard = FD_LOCK.read().await;
    let up_dir = TempDir::new().unwrap();
    let up_root = crust_config::CrustRoot::from_path(up_dir.path()).unwrap();
    crust_config::init_root(&up_root).unwrap();

    let mut up_cfg = SeedcrustConfig::default();
    up_cfg.server.bind_addr = "127.0.0.1".to_string();
    up_cfg.server.port = 0;
    up_cfg.ringbuffer.size_bytes = 64 * 1024;
    up_cfg.shm.enabled = false;

    let up_svc = SeedcrustService::start(up_cfg, &up_root, None)
        .await
        .unwrap();
    up_svc
        .pipeline
        .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", 1))
        .unwrap();

    let down_dir = TempDir::new().unwrap();
    let down_root = crust_config::CrustRoot::from_path(down_dir.path()).unwrap();
    crust_config::init_root(&down_root).unwrap();
    let state_file = down_dir.path().join("chain.state");

    let mut down_cfg = SeedcrustConfig::default();
    down_cfg.server.bind_addr = "127.0.0.1".to_string();
    down_cfg.server.port = 0;
    down_cfg.ringbuffer.size_bytes = 64 * 1024;
    down_cfg.shm.enabled = false;
    down_cfg.drivers.chain.push(ChainDriverConfig {
        name: "up1".into(),
        enabled: true,
        endpoint: format!("slink://127.0.0.1:{}", up_svc.tcp_addr.port()),
        stations: vec!["XX_UP:00_B_H_Z".into()],
        state_file: state_file.to_string_lossy().into_owned(),
        state_format: "v2".into(),
        backoff_initial_ms: 50,
        backoff_max_ms: 200,
        ..Default::default()
    });

    // Run 1: receive live seq 2 and persist statefile on shutdown.
    let down_svc = SeedcrustService::start(down_cfg.clone(), &down_root, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    up_svc
        .pipeline
        .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", 2))
        .unwrap();
    wait_for_ring_len(&down_svc, 1).await;
    down_svc.shutdown().await;
    assert!(state_file.exists());

    // Downtime: upstream ingests 3 records while downstream is stopped.
    for tag in 3..=5 {
        up_svc
            .pipeline
            .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", tag))
            .unwrap();
    }

    // Run 2: restart with fresh ring and saved statefile; must backfill downtime records before live seq 6.
    let mut down_cfg2 = down_cfg;
    down_cfg2.ringbuffer.path = down_dir
        .path()
        .join("ring2.bin")
        .to_string_lossy()
        .into_owned();
    let down_svc2 = SeedcrustService::start(down_cfg2, &down_root, None)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(150)).await;
    up_svc
        .pipeline
        .ingest_record(&build_ms3_with_seq("FDSN:XX_UP_00_B_H_Z", 6))
        .unwrap();

    wait_for_ring_len(&down_svc2, 1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        down_svc2.ring.read().unwrap().len(),
        4,
        "expected 3 downtime backfill records plus 1 live record"
    );

    down_svc2.shutdown().await;
    up_svc.shutdown().await;
}

#[tokio::test]
async fn legacy_pipe_driver_survives_read_fd_63() {
    let _fd_guard = FD_LOCK.write().await;
    let dir = TempDir::new().unwrap();
    let payload_path = dir.path().join("fd63_read63.bin");
    let ms2 = make_ms2("XX", "FD63", "BHZ", 9);
    let ms_hdr = PluginPacketHeader {
        packtype: PluginPacketType::Mseed as i32,
        station: "XX.FD63".into(),
        channel: String::new(),
        year: 0,
        yday: 0,
        hour: 0,
        minute: 0,
        second: 0,
        usec: 0,
        usec_correction: 0,
        timing_quality: 0,
        data_size: ms2.len() as i32,
    };
    let mut wire = ms_hdr.encode().to_vec();
    wire.extend_from_slice(&ms2);
    fs::write(&payload_path, &wire).unwrap();

    // Occupy all FDs up to PLUGIN_FD - 1 (62) so pipe2() returns read_fd == 63, write_fd == 64.
    let mut dummy_fds = Vec::new();
    loop {
        let f = OpenOptions::new().read(true).open("/dev/null").unwrap();
        let fd = f.as_raw_fd();
        if fd < PLUGIN_FD {
            dummy_fds.push(f);
            if fd == PLUGIN_FD - 1 {
                break;
            }
        } else {
            drop(f);
            break;
        }
    }

    let cfg = LegacyPipeDriverConfig {
        quiet_warn_secs: 0,
        name: "leg63".into(),
        enabled: true,
        command: "/bin/bash".into(),
        args: vec![
            "-c".into(),
            format!("cat '{}' >&63 && sleep 5", payload_path.display()),
        ],
        append_plugin_name: false,
        restart_delay_ms: 200,
        shutdown_timeout_ms: 500,
    };

    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let mut drv = LegacyPipeDriver::new(cfg);
    drv.start(tx).await.unwrap();

    let pkt = tokio::time::timeout(Duration::from_millis(800), rx.recv())
        .await
        .expect("timed out waiting for fd 63 packet when read_fd == 63")
        .expect("channel closed unexpectedly");
    assert_eq!(pkt.raw_mseed, ms2);

    drv.stop().await.unwrap();
    drop(dummy_fds);
}

#[test]
fn mseedscan_driver_streams_multi_mb_file_across_chunk_boundaries() {
    let dir = TempDir::new().unwrap();
    let scan_dir = dir.path().join("big_spool");
    fs::create_dir_all(&scan_dir).unwrap();
    let big_file = scan_dir.join("concat.mseed");

    // Build ~8 MiB concatenated miniSEED file mixing variable-length v3 and 512B v2 records
    // so records straddle 256 KiB chunk boundaries and are substantial enough to detect blocking.
    let ms2_template = make_ms2("IU", "ANMO", "BHZ", 1);
    let ms3_template = make_ms3("FDSN:IU_ANMO_00_B_H_N", 2);
    let mut file_bytes = Vec::with_capacity(9 * 1024 * 1024);
    let mut expected_count = 0usize;
    let mut idx = 0usize;
    while file_bytes.len() < 8 * 1024 * 1024 {
        if idx.is_multiple_of(7) {
            file_bytes.extend_from_slice(&ms3_template);
        } else {
            file_bytes.extend_from_slice(&ms2_template);
        }
        expected_count += 1;
        idx += 1;
    }
    fs::write(&big_file, &file_bytes).unwrap();

    let state_file = dir.path().join("big_scan.state");
    let cfg = MseedScanDriverConfig {
        name: "bigscan".into(),
        enabled: true,
        dirs: vec![scan_dir.to_string_lossy().into_owned()],
        max_recursion: 2,
        scan_interval_ms: 500,
        state_file: state_file.to_string_lossy().into_owned(),
        state_save_interval_secs: 60,
        ..Default::default()
    };

    // Single-threaded Tokio runtime: blocking read_to_end on the worker thread stalls the runtime
    // until the entire 8 MiB file is read & parsed before any other spawned task can run.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let mut drv = MseedScanDriver::new(cfg);
        drv.start(tx).await.unwrap();

        let t0 = std::time::Instant::now();
        let probe = tokio::spawn(async move { t0.elapsed() });
        let probe_delay = probe.await.unwrap();
        assert!(
            probe_delay < Duration::from_millis(25),
            "MseedScanDriver blocked Tokio worker thread for {probe_delay:?}"
        );

        let mut received = 0usize;
        while received < expected_count {
            let _pkt = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .expect("timed out receiving chunked mseedscan packets")
                .expect("driver channel closed early");
            received += 1;
        }
        assert_eq!(received, expected_count);
        drv.stop().await.unwrap();
    });
}

#[tokio::test]
async fn mseedscan_driver_ingests_record_larger_than_scan_chunk() {
    let dir = TempDir::new().unwrap();
    let scan_dir = dir.path().join("big_record_spool");
    fs::create_dir_all(&scan_dir).unwrap();
    let rec_file = scan_dir.join("oversize.mseed");

    let sid = SourceId::from_nslc("IU", "BIG", "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 7, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512 * 1024;
    let samples: Vec<i32> = (0..10_000).collect();
    let packed = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap().0;
    assert_eq!(packed.len(), 1);
    let ms2_big = &packed[0];
    assert_eq!(ms2_big.len(), 512 * 1024);

    let ms2_small = make_ms2("IU", "BIG", "BHN", 9);

    let mut wire = Vec::with_capacity(ms2_big.len() + ms2_small.len());
    wire.extend_from_slice(ms2_big);
    wire.extend_from_slice(&ms2_small);
    fs::write(&rec_file, &wire).unwrap();

    let state_file = dir.path().join("oversize_scan.state");
    let cfg = MseedScanDriverConfig {
        name: "oversize_scan".into(),
        enabled: true,
        dirs: vec![scan_dir.to_string_lossy().into_owned()],
        max_recursion: 2,
        scan_interval_ms: 100,
        state_file: state_file.to_string_lossy().into_owned(),
        state_save_interval_secs: 60,
        ..Default::default()
    };

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let mut drv = MseedScanDriver::new(cfg);
    drv.start(tx).await.unwrap();

    let pkt1 = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out receiving >256 KiB miniSEED record from MseedScanDriver")
        .expect("channel closed unexpectedly");
    assert_eq!(pkt1.raw_mseed, *ms2_big);

    let pkt2 = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out receiving trailing 512B miniSEED record after >256 KiB record")
        .expect("channel closed unexpectedly");
    assert_eq!(pkt2.raw_mseed, ms2_small);

    drv.stop().await.unwrap();
}

/// Service with one `legacy_pipe` driver whose child records its PID in `pid_file` then sleeps.
async fn start_pid_driver_service(
    dir: &TempDir,
    sleep_secs: u32,
) -> (SeedcrustService, SeedcrustConfig, std::path::PathBuf) {
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let pid_file = dir.path().join("driver.pid");
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    cfg.drivers.legacy_pipe = vec![pid_driver_config(&pid_file, sleep_secs)];
    let svc = SeedcrustService::start(cfg.clone(), &root, None)
        .await
        .unwrap();
    (svc, cfg, pid_file)
}

fn pid_driver_config(pid_file: &std::path::Path, sleep_secs: u32) -> LegacyPipeDriverConfig {
    LegacyPipeDriverConfig {
        quiet_warn_secs: 0,
        name: "pid".into(),
        enabled: true,
        command: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!(
                "echo $$ > '{}'; exec sleep {sleep_secs}",
                pid_file.display()
            ),
        ],
        append_plugin_name: false,
        restart_delay_ms: 100,
        shutdown_timeout_ms: 500,
    }
}

async fn read_pid(pid_file: &std::path::Path) -> u32 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(s) = fs::read_to_string(pid_file)
            && let Ok(pid) = s.trim().parse()
        {
            return pid;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "driver pid file never appeared"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn pid_alive(pid: u32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

#[tokio::test]
async fn reload_with_only_auth_change_keeps_drivers_running() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let (svc, cfg, pid_file) = start_pid_driver_service(&dir, 600).await;
    let pid = read_pid(&pid_file).await;

    let mut next = cfg.clone();
    next.server.organization = "Reloaded".into();
    next.server.require_auth = true;
    svc.reload(&next, None).await.unwrap();
    // A restart would have rewritten the pid file within restart_delay_ms.
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(read_pid(&pid_file).await, pid, "driver was restarted");
    assert!(pid_alive(pid), "driver process was killed");
    svc.shutdown().await;
}

#[tokio::test]
async fn reload_with_remote_auth_source_keeps_active_snapshot_and_drivers() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let (svc, cfg, pid_file) = start_pid_driver_service(&dir, 600).await;
    let pid = read_pid(&pid_file).await;

    let mut local = cfg.clone();
    local.auth.jwt_hs256_secret = "local-secret".into();
    svc.reload(&local, None).await.unwrap();
    let caps = |svc: &SeedcrustService| {
        svc.runtime_snapshot
            .read()
            .unwrap()
            .metadata("2024-01-01T00:00:00Z", true)
            .capabilities
    };
    assert!(caps(&svc).iter().any(|c| c == "AUTH:JWT"));

    let mut bad = local.clone();
    bad.auth.jwt_jwks_urls = vec!["https://idp.example/jwks.json".into()];
    let err = svc
        .reload(&bad, None)
        .await
        .expect_err("remote auth source must be rejected on reload");
    assert!(err.contains("jwt_jwks_urls"), "{err}");

    // The failed reload replaced neither the auth snapshot nor the running driver.
    assert!(caps(&svc).iter().any(|c| c == "AUTH:JWT"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(read_pid(&pid_file).await, pid, "driver was restarted");
    assert!(pid_alive(pid), "driver process was killed");
    svc.shutdown().await;
}

#[tokio::test]
async fn reload_with_changed_driver_config_restarts_drivers() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let (svc, cfg, pid_file) = start_pid_driver_service(&dir, 600).await;
    let pid = read_pid(&pid_file).await;

    let mut next = cfg.clone();
    next.drivers.legacy_pipe = vec![pid_driver_config(&pid_file, 601)];
    svc.reload(&next, None).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while read_pid(&pid_file).await == pid {
        assert!(
            tokio::time::Instant::now() < deadline,
            "driver was not restarted"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!pid_alive(pid), "old driver process still running");
    svc.shutdown().await;
}

/// Readers must not be able to attach to the ring of an earlier run once `shm` is switched off.
#[tokio::test]
async fn disabled_shm_removes_the_ring_of_an_earlier_run() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.path = dir.path().join("stale.shm").to_string_lossy().into_owned();

    let svc = SeedcrustService::start(cfg.clone(), &root, None)
        .await
        .unwrap();
    svc.shutdown().await;
    assert!(dir.path().join("stale.shm").exists());

    cfg.shm.enabled = false;
    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    assert!(!dir.path().join("stale.shm").exists());
    svc.shutdown().await;
}

/// SeedLink v3 server for `XX_UP`: with `records` it sends one every 100 ms on each connection, else
/// it only answers `INFO` probes. Returns the port, the connection count and the probe count.
async fn spawn_streaming_seedlink(records: bool) -> (u16, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns: Arc<AtomicUsize> = Arc::default();
    let probes: Arc<AtomicUsize> = Arc::default();
    let (conns_bg, probes_bg) = (Arc::clone(&conns), Arc::clone(&probes));
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (conns, probes) = (Arc::clone(&conns_bg), Arc::clone(&probes_bg));
            tokio::spawn(async move {
                let mut socket = tokio::io::BufReader::new(socket);
                let mut line = String::new();
                while socket.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let mut reply = b"OK\r\n".to_vec();
                    if line.starts_with("HELLO") {
                        conns.fetch_add(1, Ordering::SeqCst);
                        reply = b"SeedLink v3.3 (mock)\r\nmock\r\n".to_vec();
                    } else if line.starts_with("INFO") {
                        probes.fetch_add(1, Ordering::SeqCst);
                        reply.clear();
                        for frame in chunk_v3_info_xml(b"<seedlink/>").unwrap().iter() {
                            reply.extend(frame.encode().unwrap());
                        }
                    } else if line == "END\r\n" {
                        if records {
                            break;
                        }
                        reply.clear(); // quiet: keep answering probes, send no record
                    }
                    line.clear();
                    if socket.write_all(&reply).await.is_err() {
                        return;
                    }
                }
                if !records {
                    return;
                }
                for tag in 1.. {
                    let mut frame = format!("SL{tag:06X}").into_bytes();
                    frame.extend(make_ms2("XX", "UP", "BHZ", tag));
                    if socket.write_all(&frame).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
        }
    });
    (port, conns, probes)
}

/// #164: how many connections a quiet upstream sees over 2.5 s with `io_timeout_secs = 1`.
async fn connections_to_quiet_upstream(keepalive_secs: u64) -> (usize, usize) {
    let (port, conns, probes) = spawn_streaming_seedlink(false).await;
    let mut driver = ChainDriver::new(ChainDriverConfig {
        io_timeout_secs: 1,
        keepalive_secs,
        ..ending_chain_config(port)
    });
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    driver.start(tx).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    driver.stop().await.unwrap();
    (conns.load(Ordering::SeqCst), probes.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_quiet_upstream_that_answers_keepalives_keeps_one_connection() {
    let (conns, probes) = connections_to_quiet_upstream(1).await;
    assert_eq!(conns, 1, "reconnected despite keepalives");
    assert!(probes >= 1, "no keepalive probe was sent");
}

#[tokio::test]
async fn a_quiet_upstream_without_keepalive_is_reconnected() {
    let (conns, probes) = connections_to_quiet_upstream(0).await;
    assert!(conns >= 2, "{conns} connection(s)");
    assert_eq!(probes, 0);
}

/// Child of [`state_file_problems_are_logged_once`].
#[tokio::test]
async fn child_state_file_problems() {
    let dir = TempDir::new().unwrap();
    let blocker = dir.path().join("blocker");
    fs::write(&blocker, "x").unwrap();
    let garbage = dir.path().join("garbage.state");
    fs::write(&garbage, "not a state line\n").unwrap();
    let closed = ChainDriverConfig {
        endpoint: "slink://127.0.0.1:1".into(),
        ..ending_chain_config(1)
    };
    for cfg in [
        ChainDriverConfig {
            name: "nostate".into(),
            ..closed.clone()
        },
        ChainDriverConfig {
            name: "garbage".into(),
            state_file: garbage.to_string_lossy().into_owned(),
            ..closed.clone()
        },
        ChainDriverConfig {
            name: "unreadable".into(),
            state_file: dir.path().to_string_lossy().into_owned(),
            ..closed
        },
    ] {
        let mut driver = ChainDriver::new(cfg);
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        driver.start(tx).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        driver.stop().await.unwrap();
    }

    // Each END ends in a save, and the parent of the State File is a regular file.
    let (port, conns) = spawn_ending_seedlink(vec![1..=1, 2..=2, 3..=3]).await;
    let mut driver = ChainDriver::new(ChainDriverConfig {
        name: "unsaved".into(),
        state_file: blocker.join("state").to_string_lossy().into_owned(),
        ..ending_chain_config(port)
    });
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    driver.start(tx).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while conns.lock().unwrap().len() < 4 {
        assert!(Instant::now() < deadline, "no third END");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    driver.stop().await.unwrap();
}

#[test]
fn state_file_problems_are_logged_once() {
    let stdout = run_in_child("child_state_file_problems");
    let count = |name: &str, text: &str| {
        stdout
            .lines()
            .filter(|l| l.contains("WARN") && l.contains(&format!("'{name}'")) && l.contains(text))
            .count()
    };
    assert_eq!(count("nostate", "no state_file"), 1, "{stdout}");
    assert_eq!(count("garbage", "malformed"), 1, "{stdout}");
    assert_eq!(count("unreadable", "cannot load"), 1, "{stdout}");
    assert_eq!(count("unsaved", "cannot save"), 1, "{stdout}");
    assert!(stdout.contains("blocker/state"), "{stdout}");
}

async fn start_empty_service(dir: &TempDir) -> SeedcrustService {
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;
    SeedcrustService::start(cfg, &root, None).await.unwrap()
}

fn config_with(drivers: seedcrust::config::DriversConfig) -> SeedcrustConfig {
    SeedcrustConfig {
        drivers,
        ..Default::default()
    }
}

#[tokio::test]
async fn reload_with_an_invalid_driver_entry_leaves_the_running_driver_alone() {
    let _fd_guard = FD_LOCK.read().await;
    let (port, conns, _) = spawn_streaming_seedlink(true).await;
    let dir = TempDir::new().unwrap();
    let svc = start_empty_service(&dir).await;
    let good = ending_chain_config(port);
    let mut cfg = config_with(seedcrust::config::DriversConfig {
        chain: vec![good.clone()],
        ..Default::default()
    });
    svc.reload(&cfg, None).await.unwrap();
    wait_for_ring_len(&svc, 2).await;

    cfg.auth.jwt_hs256_secret = "new-secret".into();
    cfg.drivers.chain.push(ChainDriverConfig {
        name: "bad".into(),
        endpoint: "http://127.0.0.1:1".into(),
        ..good
    });
    let err = svc.reload(&cfg, None).await.expect_err("invalid entry");
    assert!(err.contains("'bad'"), "{err}");

    let before = svc.ring.read().unwrap().len();
    wait_for_ring_len(&svc, before + 3).await;
    assert_eq!(conns.load(Ordering::SeqCst), 1, "driver was restarted");
    let caps = svc
        .runtime_snapshot
        .read()
        .unwrap()
        .metadata("2024-01-01T00:00:00Z", true)
        .capabilities;
    assert!(!caps.iter().any(|c| c == "AUTH:JWT"), "auth was replaced");
    svc.shutdown().await;
}

#[tokio::test]
async fn reload_starts_the_later_drivers_when_one_fails_to_start() {
    let _fd_guard = FD_LOCK.read().await;
    let dir = TempDir::new().unwrap();
    let svc = start_empty_service(&dir).await;
    let blocker = dir.path().join("blocker");
    fs::write(&blocker, "x").unwrap();
    let pid_file = dir.path().join("driver.pid");
    let drivers = seedcrust::config::DriversConfig {
        mseedfifo: vec![MseedFifoDriverConfig {
            name: "fifo".into(),
            fifo_path: blocker.join("sub/fifo").to_string_lossy().into_owned(),
            ..Default::default()
        }],
        legacy_pipe: vec![pid_driver_config(&pid_file, 600)],
        ..Default::default()
    };

    let cfg = config_with(drivers);
    let err = svc
        .reload(&cfg, None)
        .await
        .expect_err("the FIFO cannot be created");
    assert!(err.contains("I/O"), "{err}");
    let pid = read_pid(&pid_file).await;
    assert!(pid_alive(pid), "later driver was not started");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let fifo = svc
            .driver_status
            .read()
            .unwrap()
            .iter()
            .find(|s| s.name == "fifo")
            .cloned();
        if let Some(s) = fifo {
            assert!(!s.running);
            assert_eq!(s.problem.as_deref(), Some("not running"));
            break;
        }
        assert!(Instant::now() < deadline, "failed driver is not reported");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The same config again: the failed driver is retried.
    fs::remove_file(&blocker).unwrap();
    svc.reload(&cfg, None).await.unwrap();
    assert!(blocker.join("sub/fifo").exists());
    svc.shutdown().await;
}
