//! Heap budget for the ring index: a filled ring's heap must scale with a small fixed
//! number of bytes per entry, not with cloned stream identifiers. One binary per file,
//! so the counting `#[global_allocator]` here does not affect the other integration tests.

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
const STATIONS: usize = 1147;

/// Realistic production shape: 1,147 stations x 3 channels, 6 networks, 5-char station
/// codes, location "00" on half the stations and empty on the rest.
fn realistic_records() -> Vec<Vec<u8>> {
    let t0 = NsTime::from_ymd_hms_ns(2026, 12, 1, 0, 0, 0, 0).unwrap();
    let mut ids = Vec::new();
    for i in 0..STATIONS {
        let net = NETS[i % NETS.len()];
        let sta = format!("S{i:04}");
        let loc = if i % 2 == 0 { "00" } else { "" };
        for c in CHANS {
            ids.push(SourceId::from_nslc(net, &sta, loc, c).unwrap());
        }
    }
    ids.iter()
        .enumerate()
        .map(|(k, sid)| {
            let mut o =
                PackOptions::new(sid.clone(), NsTime(t0.0 + k as i64 * 4_000_000_000), 100.0);
            o.encoding = Encoding::Steim2;
            o.record_len = 512;
            pack_v2(&o, SampleSlice::I32(&[1, 2, 3, 4]))
                .unwrap()
                .0
                .pop()
                .unwrap()
        })
        .collect()
}

#[test]
fn full_ring_heap_per_entry_within_budget() {
    let dir = TempDir::new().unwrap();
    let records = realistic_records();
    let ring_bytes = 8 * 1024 * 1024;
    let slot = 40 + 512usize;
    let cap_entries = (ring_bytes - 4096) / slot;
    let n = cap_entries + cap_entries / 5; // overfill 20% so eviction runs

    let h0 = LIVE.load(Relaxed);
    let mut rb = RingBuffer::open_or_create(dir.path().join("heap.bin"), ring_bytes).unwrap();
    for k in 0..n {
        rb.append(&records[k % records.len()]).unwrap();
    }
    let held = rb.len();
    let total = LIVE.load(Relaxed) - h0;
    let index = rb.index_heap_bytes();
    let windows = rb.stream_window_heap_bytes();
    let per_stream = (total - index - windows) as f64 / (STATIONS * CHANS.len()) as f64;
    println!(
        "entries={held} total={:.1} B/entry index={:.1} windows={:.1} other={per_stream:.1} B/stream",
        total as f64 / held as f64,
        index as f64 / held as f64,
        windows as f64 / held as f64,
    );

    assert!(held > 0);
    assert_eq!(
        std::mem::size_of::<seedcrust::ringbuffer::RingIndexEntry>(),
        48
    );
    // The index is fixed-size entries only: no per-entry strings, so a full ring sits at
    // about 52 B/entry (power-of-two VecDeque slack over the 48 B entry).
    assert!(
        index as f64 / held as f64 <= 64.0,
        "index is {:.1} B/entry",
        index as f64 / held as f64
    );
    // The stream window deques are a separate, out-of-scope cost; bound them too so a
    // regression that reintroduced per-entry clones here would still be caught.
    assert!(
        windows as f64 / held as f64 <= 64.0,
        "window deques are {:.1} B/entry",
        windows as f64 / held as f64
    );
    // Per-stream overhead (interned ids and stats) is O(distinct streams), not O(entries).
    assert!(
        per_stream <= 2048.0,
        "per-stream overhead is {per_stream:.1} B"
    );
}
