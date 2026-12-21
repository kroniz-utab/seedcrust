//! Cost of the ring operations that run under the write lock, at the shape of a 16 GiB ring:
//! 256 segments of 3,900 streams. Ignored by default (about a minute of appends); run with
//! `cargo test -p seedcrust --release --test ring_scale -- --ignored --nocapture`, optionally
//! with `RING_SCALE_DIR` pointing at the disk to measure.

use std::time::Instant;

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use seedcrust::ringbuffer::RingBuffer;

const SEGMENTS: usize = 256;
const STREAMS: usize = 3_900;
const SLOT: usize = 552;

/// Stream `i`'s record of round `lap`: ten seconds on from the last, as live data is.
fn rec(i: usize, lap: usize) -> Vec<u8> {
    let sta = format!("S{:04}", i / 3);
    let cha = ["HHZ", "HHN", "HHE"][i % 3];
    let sid = SourceId::from_nslc("XX", &sta, "00", cha).unwrap();
    let t =
        NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, 0, 0).unwrap().0 + lap as i64 * 10_000_000_000;
    let t = NsTime(t);
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn scratch() -> tempfile::TempDir {
    match std::env::var_os("RING_SCALE_DIR") {
        Some(dir) => tempfile::tempdir_in(dir).unwrap(),
        None => tempfile::tempdir().unwrap(),
    }
}

/// An append that rotates a full ring evicts one segment; its cost must stay a few ms.
#[test]
#[ignore = "a minute of appends; run in release"]
fn eviction_and_startup_trim_stay_cheap_at_256_segments_of_3900_streams() {
    let dir = scratch();
    let path = dir.path().join("ring");
    let segment = STREAMS * SLOT;
    let mut rb = RingBuffer::open_with_segment_bytes(&path, SEGMENTS * segment, segment).unwrap();
    let mut rotations = Vec::new();
    for i in 0..SEGMENTS * STREAMS {
        let r = rec(i % STREAMS, i / STREAMS);
        let t = Instant::now();
        rb.append(&r).unwrap();
        if i % STREAMS == 0 && i > 0 {
            rotations.push(t.elapsed().as_secs_f64() * 1e3);
        }
    }
    // The append that opens a segment (the 3 ms sidecar write) and, from here on, also evicts.
    let mut evictions = Vec::new();
    for lap in SEGMENTS..SEGMENTS + 16 {
        for i in 0..STREAMS {
            let r = rec(i, lap);
            let t = Instant::now();
            rb.append(&r).unwrap();
            if i == 0 {
                evictions.push(t.elapsed().as_secs_f64() * 1e3);
            }
        }
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    };
    let (with, without) = (median(&mut evictions), median(&mut rotations));
    println!("rotating append ms: {without:.2} while filling, {with:.2} when it also evicts");

    rb.graceful_shutdown().unwrap();
    drop(rb);
    let t = Instant::now();
    let rb = RingBuffer::open_with_segment_bytes(&path, SEGMENTS / 2 * segment, segment).unwrap();
    let trim = t.elapsed().as_secs_f64();
    println!(
        "startup with the budget halved (128 segments evicted): {trim:.2} s, {} left",
        rb.len()
    );
    assert!(
        with - without < 5.0,
        "an eviction takes {:.2} ms",
        with - without
    );
}

fn rss_anon_mib() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kib: f64 = status
        .lines()
        .find_map(|l| l.strip_prefix("RssAnon:"))
        .and_then(|v| v.trim().trim_end_matches(" kB").parse().ok())
        .unwrap();
    kib / 1024.0
}

/// Fill a ring of `RING_SCALE_GIB` (default 4) GiB with the records of 3,900 streams, ticking
/// the flush task's work every 250,000 records, then time a shutdown and a restart.
#[test]
#[ignore = "writes RING_SCALE_GIB of data; run in release"]
fn fill_then_shut_down_and_restart() {
    let gib: usize = std::env::var("RING_SCALE_GIB").map_or(4, |v| v.parse().unwrap());
    let size = gib << 30;
    let segment = seedcrust::ringbuffer::auto_segment_bytes(size);
    let dir = scratch();
    let path = dir.path().join("ring");
    let mut rb = RingBuffer::open_with_segment_bytes(&path, size, segment).unwrap();
    let records = size / SLOT - segment / SLOT;
    let t = Instant::now();
    for i in 0..records {
        rb.append(&rec(i % STREAMS, i / STREAMS)).unwrap();
        if i % 250_000 == 249_999 {
            let synced: Vec<u64> = rb
                .take_writeback()
                .into_iter()
                .filter_map(|w| w.flush().unwrap())
                .collect();
            rb.mark_synced(&synced);
        }
    }
    println!(
        "{gib} GiB, {} MiB segments: {records} records in {:.0} s, RssAnon {:.0} MiB",
        segment >> 20,
        t.elapsed().as_secs_f64(),
        rss_anon_mib()
    );
    let t = Instant::now();
    rb.graceful_shutdown().unwrap();
    println!(
        "shutdown right after the fill: {:.2} s",
        t.elapsed().as_secs_f64()
    );
    drop(rb);
    let t = Instant::now();
    let rb = RingBuffer::open_with_segment_bytes(&path, size, segment).unwrap();
    println!(
        "restart (page cache warm): {:.2} s, {} records, RssAnon {:.0} MiB",
        t.elapsed().as_secs_f64(),
        rb.len(),
        rss_anon_mib()
    );
}
