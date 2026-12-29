//! Heap budget for the ring index: it must grow with segments and streams, not with packets.
//! One binary per file, so the counting `#[global_allocator]` here does not affect the other
//! integration tests.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use seedcrust::ringbuffer::RingBuffer;
use tempfile::TempDir;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to `System` unchanged; the counter only observes sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_add(new_size, Relaxed);
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

const NETS: [&str; 6] = ["IU", "GE", "II", "AU", "NZ", "TW"];
const CHANS: [&str; 3] = ["HHZ", "HHN", "HHE"];
const STATIONS: usize = 200;
const SEGMENTS: usize = 4;

/// Realistic production shape: 3 channels per station, 6 networks, 5-char station codes,
/// location "00" on half the stations and empty on the rest.
fn realistic_records() -> Vec<Vec<u8>> {
    let t0 = NsTime::from_ymd_hms_ns(2026, 12, 1, 0, 0, 0, 0).unwrap();
    let mut recs = Vec::new();
    for i in 0..STATIONS {
        let net = NETS[i % NETS.len()];
        let sta = format!("S{i:04}");
        let loc = if i % 2 == 0 { "00" } else { "" };
        for c in CHANS {
            let sid = SourceId::from_nslc(net, &sta, loc, c).unwrap();
            let mut opts = PackOptions::new(sid, t0, 100.0);
            opts.encoding = Encoding::Steim2;
            opts.record_len = 512;
            recs.push(
                pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
                    .unwrap()
                    .0
                    .pop()
                    .unwrap(),
            );
        }
    }
    recs
}

/// `(records retained, heap held)` by a ring of `SEGMENTS` segments after wrapping twice.
fn filled(records: &[Vec<u8>], per_segment: usize) -> (usize, usize) {
    let segment = per_segment * 552;
    let dir = TempDir::new().unwrap();
    let h0 = LIVE.load(Relaxed);
    let mut rb =
        RingBuffer::open_with_segment_bytes(dir.path().join("heap"), SEGMENTS * segment, segment)
            .unwrap();
    for k in 0..2 * SEGMENTS * per_segment {
        rb.append(&records[k % records.len()]).unwrap();
    }
    (rb.len(), LIVE.load(Relaxed) - h0)
}

#[test]
fn index_heap_stays_flat_as_records_grow_at_a_fixed_segment_count() {
    let records = realistic_records();
    let (small_len, small_heap) = filled(&records, 5_000);
    let (large_len, large_heap) = filled(&records, 40_000);
    assert!(large_len >= 7 * small_len);

    let per_record = (large_heap as f64 - small_heap as f64) / (large_len - small_len) as f64;
    println!(
        "{small_len} records: {small_heap} B; {large_len} records: {large_heap} B; \
         {per_record:.2} B per added record"
    );
    // Only the open segment keeps one offset per record (8 B, at most a quarter of the ring
    // here); the fixed-entry index this replaces held more than 50 B per record.
    assert!(per_record < 6.0, "{per_record:.2} B per added record");
}
