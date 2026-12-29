//! A disk write that stalls under the ring lock must not freeze the Tokio workers: the runtime
//! here has a single one, so anything that waits for the lock on it delays the timer.

use std::time::{Duration, Instant};

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use seedcrust::SeedcrustService;
use seedcrust::config::SeedcrustConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const HOLD: Duration = Duration::from_secs(1);

fn record() -> Vec<u8> {
    let sid = SourceId::from_nslc("XX", "AAA", "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

/// Reads until `done` accepts everything received so far.
async fn read_until(client: &mut TcpStream, done: impl Fn(&[u8]) -> bool) {
    let mut got = Vec::new();
    let mut buf = [0; 1024];
    while !done(&got) {
        let n = client.read(&mut buf).await.unwrap();
        assert!(n > 0, "closed after {:?}", String::from_utf8_lossy(&got));
        got.extend_from_slice(&buf[..n]);
    }
}

fn lines(n: usize) -> impl Fn(&[u8]) -> bool {
    move |got| got.iter().filter(|&&b| b == b'\n').count() >= n
}

/// Holds the ring write lock for [`HOLD`] while `request` runs, and checks that the request is
/// served only after the release and that a 10 ms timer kept firing meanwhile.
async fn assert_no_stall(request: &str) {
    let dir = tempfile::TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.shm.enabled = false;
    cfg.ringbuffer.size_bytes = 1 << 20;
    // Only the flush case wants a tick (the service clamps the interval to 100 ms) under the lock.
    cfg.ringbuffer.flush_interval_ms = if request == "flush" { 100 } else { 60_000 };
    let fifo = dir.path().join("fifo");
    cfg.drivers.mseedfifo.push(
        serde_json::from_value(serde_json::json!({ "enabled": true, "fifo_path": fifo })).unwrap(),
    );
    let service = SeedcrustService::start(cfg, &root, None).await.unwrap();
    service.pipeline.ingest_record(&record()).unwrap();

    let mut client = TcpStream::connect(service.tcp_addr).await.unwrap();
    client.write_all(b"HELLO\r\n").await.unwrap();
    read_until(&mut client, lines(2)).await;
    if request == "data" || request == "stream" {
        client
            .write_all(b"STATION AAA XX\r\nDATA 000001\r\n")
            .await
            .unwrap();
        read_until(&mut client, lines(2)).await;
    }
    if request == "stream" {
        client.write_all(b"END\r\n").await.unwrap();
        read_until(&mut client, |got| got.len() >= 520).await;
    }

    let mut seq_rx = service.pipeline.subscribe_seq();
    let ring = service.pipeline.ring().clone();
    let appended = (request == "stream").then(record);
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let mut guard = ring.write().unwrap();
        locked_tx.send(()).unwrap();
        std::thread::sleep(HOLD);
        // No notify: the live session finds it with the read it planned while the lock was held.
        if let Some(raw) = appended {
            guard.append(&raw).unwrap();
        }
        let released = Instant::now();
        drop(guard);
        released
    });
    locked_rx.recv().unwrap();

    let served = async {
        match request {
            "ingest" => {
                // Opening a FIFO blocks until the driver has its read end.
                let writer = std::thread::spawn(move || std::fs::write(fifo, record()).unwrap());
                seq_rx.changed().await.unwrap();
                writer.join().unwrap();
            }
            "cat" => {
                client.write_all(b"CAT\r\n").await.unwrap();
                read_until(&mut client, |got| got.ends_with(b"END")).await;
            }
            "info" => {
                client.write_all(b"INFO STATIONS\r\n").await.unwrap();
                read_until(&mut client, |got| got.len() >= 520).await;
            }
            // END resolves the cursor and then plans the first read, both on the ring.
            "data" => {
                client.write_all(b"END\r\n").await.unwrap();
                read_until(&mut client, |got| got.len() >= 520).await;
            }
            // Any bytes from a streaming client make its session plan a read.
            "stream" => {
                client.write_all(b"x").await.unwrap();
                read_until(&mut client, |got| got.len() >= 520).await;
            }
            // Nothing to send: the flush tick is the only one after the lock.
            "flush" => tokio::time::sleep(HOLD * 2).await,
            other => panic!("unknown request {other}"),
        }
        Instant::now()
    };
    let mut worst = Duration::ZERO;
    let timer = async {
        while !holder.is_finished() {
            let before = Instant::now();
            tokio::time::sleep(Duration::from_millis(10)).await;
            worst = worst.max(before.elapsed());
        }
    };
    let (served_at, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(served, timer)
    })
    .await
    .expect("request never served");
    let released_at = holder.join().unwrap();

    assert!(worst < HOLD / 2, "{request}: a 10 ms timer took {worst:?}");
    assert!(served_at >= released_at, "{request}: served under the lock");
    service.shutdown().await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_ingest() {
    assert_no_stall("ingest").await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_cat() {
    assert_no_stall("cat").await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_info() {
    assert_no_stall("info").await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_data() {
    assert_no_stall("data").await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_a_live_stream() {
    assert_no_stall("stream").await;
}

#[tokio::test]
async fn a_stalled_ring_lock_does_not_freeze_the_flush_tick() {
    assert_no_stall("flush").await;
}
