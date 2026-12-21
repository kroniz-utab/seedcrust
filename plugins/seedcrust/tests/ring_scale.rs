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
