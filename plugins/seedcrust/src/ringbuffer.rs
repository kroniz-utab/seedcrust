use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{Ordering, fence};

use crust_mseed::{NsTime, SourceId, crc32c, parse_header};
use crust_slink_proto::{SL_ALL_DATA_SEQUENCE, v3_wire_seq};
use memmap2::{MmapMut, MmapOptions};
use thiserror::Error;

const RING_MAGIC: [u8; 8] = *b"SCRING01";
const RING_VERSION: u32 = 1;
const RING_HEADER_SIZE: usize = 4096;
const SLOT_HEADER_SIZE: usize = 40;
// Ring identity lives outside the v1 header CRC (0..56) so old binaries ignore it and old rings
// without it still pass the clean-header check.
const EPOCH_OFFSET: usize = 64;

const FLAG_DIRTY: u32 = 0;
const FLAG_CLEAN: u32 = 1;

const SLOT_MAGIC_PKCR: u32 = 0x5243_4B50; // "PKCR"
const SLOT_MAGIC_SKIP: u32 = 0x5049_4B53; // "SKIP"
const SLOT_MAGIC_WRITING: u32 = 0x5752_4954; // "WRIT"

#[derive(Debug, Error)]
pub enum RingError {
    #[error("ringbuffer I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("ringbuffer {path} is already locked by another seedcrust process")]
    Locked { path: PathBuf },
    #[error("invalid ringbuffer configuration: {0}")]
    InvalidConfig(String),
    #[error("miniSEED error: {0}")]
    Mseed(#[from] crust_mseed::MseedError),
    #[error("record length {len} exceeds ringbuffer data capacity {cap}")]
    RecordTooLarge { len: usize, cap: usize },
}

#[derive(Debug, Clone)]
pub struct RingPacket {
    pub seq: u64,
    pub mseed_version: u8,
    pub data_type: char,
    pub source_id: SourceId,
    pub station_id: String,
    pub start_time: NsTime,
    pub end_time: NsTime,
    pub raw: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(u32);

/// Interned stream identity shared by every index entry of one `SourceId`.
#[derive(Debug)]
pub(crate) struct StreamMeta {
    pub(crate) source_id: Arc<SourceId>,
    pub(crate) station_id: String,
}

/// Append-only interner of stream identities for one [`RingBuffer`] instance.
/// IDs are process-local and rebuilt on every open.
#[derive(Debug, Default)]
struct StreamInterner {
    metas: Vec<StreamMeta>,
    /// Keyed by `SourceId` (lookups go through `Arc<SourceId>: Borrow<SourceId>`); the `Arc`
    /// lets the meta share the one allocation instead of cloning the id per stream.
    by_sid: HashMap<Arc<SourceId>, StreamId>,
}

impl StreamInterner {
    fn intern(&mut self, sid: &SourceId) -> StreamId {
        if let Some(id) = self.by_sid.get(sid) {
            return *id;
        }
        let id = StreamId(self.metas.len() as u32);
        let shared = Arc::new(sid.clone());
        self.metas.push(StreamMeta {
            source_id: Arc::clone(&shared),
            station_id: format!("{}_{}", sid.network(), sid.station()),
        });
        self.by_sid.insert(shared, id);
        id
    }

    fn get(&self, id: StreamId) -> &StreamMeta {
        &self.metas[id.0 as usize]
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.metas.len()
    }
}

/// Fixed-size index entry: the stream identity is interned, so no entry owns heap.
#[derive(Debug, Clone, Copy)]
pub struct RingIndexEntry {
    pub seq: u64,
    /// Ring-virtual slot position; the physical offset is `virt_pos % data_capacity`.
    pub virt_pos: u64,
    pub start_time: NsTime,
    pub end_time: NsTime,
    pub record_len: u32,
    pub stream: StreamId,
    /// Per-record quality, not part of the interned key.
    pub data_type: char,
    pub mseed_version: u8,
}

/// Borrowed view of one index entry passed to a filtered read: ids resolved from the interner
/// plus the copy fields. `point` keeps a filter able to reason about sequence and time bounds.
#[derive(Debug, Clone, Copy)]
pub struct RingEntryView<'a> {
    pub seq: u64,
    pub start_time: NsTime,
    pub end_time: NsTime,
    pub station_id: &'a str,
    pub source_id: &'a SourceId,
    pub data_type: char,
}

#[derive(Debug, Clone)]
pub struct StreamRingStats {
    pub location: String,
    pub channel: String,
    pub data_type: char,
    pub mseed_version: u8,
    pub begin_time: NsTime,
    pub end_time: NsTime,
    pub begin_seq: u64,
    pub end_seq: u64,
    pub packet_count: u64,
}

#[derive(Debug, Clone)]
pub struct StationRingStats {
    pub station_id: String,
    pub network: String,
    pub station: String,
    pub begin_seq: u64,
    pub end_seq: u64,
    pub streams: BTreeMap<(String, String, char), StreamRingStats>,
}

#[derive(Debug, Clone, Default)]
struct StreamWindow {
    seqs: VecDeque<u64>,
    min_start: VecDeque<(u64, NsTime)>,
    max_end: VecDeque<(u64, NsTime)>,
}

type StreamWindowKey = (StreamId, char);

/// Persistent `mmap`-backed circular miniSEED packet store (`ring.bin`).
pub struct RingBuffer {
    path: PathBuf,
    _file: File,
    mmap: MmapMut,
    data_capacity: usize,
    write_pos: u64,
    oldest_pos: u64,
    next_seq: u64,
    generation: u64,
    last_flushed_write_pos: u64,
    header_dirty: bool,
    header_is_clean: bool,
    entries: VecDeque<RingIndexEntry>,
    streams: StreamInterner,
    stations: BTreeMap<String, StationRingStats>,
    stream_windows: BTreeMap<StreamWindowKey, StreamWindow>,
    /// Per station: (last evicted seq, packets evicted since start). One entry per station; feeds ring-loss reporting only.
    evicted: HashMap<String, (u64, u64)>,
    recovered_from_scan: bool,
    epoch: u64,
}

impl RingBuffer {
    /// Open an existing `ring.bin` (recovering cleanly after crash or graceful shutdown)
    /// or create and format a new ringbuffer of `size_bytes`.
    pub fn open_or_create(path: impl AsRef<Path>, size_bytes: usize) -> Result<Self, RingError> {
        let path = path.as_ref().to_path_buf();
        if size_bytes < RING_HEADER_SIZE + 4096 {
            return Err(RingError::InvalidConfig(format!(
                "ringbuffer size_bytes ({size_bytes}) must be >= {}",
                RING_HEADER_SIZE + 4096
            )));
        }

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|source| RingError::Io {
                path: path.clone(),
                source,
            })?;
        }

        let aligned_total = RING_HEADER_SIZE + ((size_bytes - RING_HEADER_SIZE) & !7);
        let existed = path.exists();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| RingError::Io {
                path: path.clone(),
                source,
            })?;

        // Single writer: take the lock before any set_len/header write so a losing second
        // instance cannot reformat a live ring. Held as long as `_file`.
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => RingError::Locked { path: path.clone() },
            TryLockError::Error(source) => RingError::Io {
                path: path.clone(),
                source,
            },
        })?;

        let existing_len = file
            .metadata()
            .map_err(|source| RingError::Io {
                path: path.clone(),
                source,
            })?
            .len() as usize;

        if !existed || existing_len < RING_HEADER_SIZE + 4096 {
            file.set_len(aligned_total as u64)
                .map_err(|source| RingError::Io {
                    path: path.clone(),
                    source,
                })?;
            // SAFETY: `file` was just sized to `aligned_total` bytes and is exclusively owned here.
            let mut mmap = unsafe { MmapOptions::new().len(aligned_total).map_mut(&file) }
                .map_err(|source| RingError::Io {
                    path: path.clone(),
                    source,
                })?;
            let data_capacity = aligned_total - RING_HEADER_SIZE;
            mmap[..RING_HEADER_SIZE].fill(0);
            let mut rb = Self {
                path,
                _file: file,
                mmap,
                data_capacity,
                write_pos: 0,
                oldest_pos: 0,
                next_seq: 1,
                generation: 1,
                last_flushed_write_pos: 0,
                header_dirty: false,
                header_is_clean: false,
                entries: VecDeque::new(),
                streams: StreamInterner::default(),
                stations: BTreeMap::new(),
                stream_windows: BTreeMap::new(),
                evicted: HashMap::new(),
                recovered_from_scan: false,
                epoch: new_epoch(),
            };
            rb.write_epoch_bytes();
            rb.write_header_bytes(FLAG_DIRTY);
            rb.mmap
                .flush_async_range(0, 64)
                .map_err(|source| RingError::Io {
                    path: rb.path.clone(),
                    source,
                })?;
            return Ok(rb);
        }

        let map_len = (existing_len - RING_HEADER_SIZE) & !7;
        let total_len = RING_HEADER_SIZE + map_len;
        // SAFETY: `file` has at least `total_len` bytes on disk.
        let mmap =
            unsafe { MmapOptions::new().len(total_len).map_mut(&file) }.map_err(|source| {
                RingError::Io {
                    path: path.clone(),
                    source,
                }
            })?;

        let mut rb = Self {
            path,
            _file: file,
            mmap,
            data_capacity: map_len,
            write_pos: 0,
            oldest_pos: 0,
            next_seq: 1,
            generation: 1,
            last_flushed_write_pos: 0,
            header_dirty: false,
            header_is_clean: false,
            entries: VecDeque::new(),
            streams: StreamInterner::default(),
            stations: BTreeMap::new(),
            stream_windows: BTreeMap::new(),
            evicted: HashMap::new(),
            recovered_from_scan: false,
            epoch: 0,
        };

        rb.load_or_recover()?;
        Ok(rb)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Identity of this ring's sequence space; changes whenever `next_seq` restarts at 1.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn recovered_from_scan(&self) -> bool {
        self.recovered_from_scan
    }

    pub fn has_pending_flush(&self) -> bool {
        self.write_pos != self.last_flushed_write_pos || self.header_dirty
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Upper bound of `station`'s packets at or after `from_seq` that the ring has already evicted.
    /// `None` when none were evicted (nothing lost), so a quiet station resuming from an old seq is not loss.
    /// shortcut: not persisted, so evictions before a seedcrust restart are not seen; fine for monitoring.
    pub fn evicted_since(&self, station: &str, from_seq: u64) -> Option<u64> {
        let &(last_seq, count) = self.evicted.get(station)?;
        (last_seq >= from_seq).then(|| count.min(last_seq - from_seq + 1))
    }

    pub fn oldest_seq(&self) -> Option<u64> {
        self.entries.front().map(|e| e.seq)
    }

    pub fn newest_seq(&self) -> Option<u64> {
        self.entries.back().map(|e| e.seq)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn station_stats(&self) -> &BTreeMap<String, StationRingStats> {
        &self.stations
    }

    /// Append a raw miniSEED v2 or v3 record, returning its newly assigned 64-bit [`Sequence`](u64).
    pub fn append(&mut self, raw: &[u8]) -> Result<RingPacket, RingError> {
        let hdr = parse_header(raw)?;
        let record_len = raw.len();
        let aligned_len = (SLOT_HEADER_SIZE + record_len + 7) & !7;
        if aligned_len > self.data_capacity {
            return Err(RingError::RecordTooLarge {
                len: aligned_len,
                cap: self.data_capacity,
            });
        }

        if self.header_is_clean {
            // Transition header from FLAG_CLEAN -> FLAG_DIRTY once without synchronous msync
            // before mutating ring slots so any subsequent crash triggers scan recovery.
            self.write_header_bytes(FLAG_DIRTY);
            fence(Ordering::Release);
            self.header_is_clean = false;
            self.header_dirty = true;
        }

        let phys_off = (self.write_pos % self.data_capacity as u64) as usize;
        let remaining = self.data_capacity - phys_off;
        let (need_skip, slot_virt_pos, slot_phys_off, total_advance) = if remaining < aligned_len {
            (
                Some((phys_off, remaining)),
                self.write_pos + remaining as u64,
                0usize,
                remaining + aligned_len,
            )
        } else {
            (None, self.write_pos, phys_off, aligned_len)
        };

        // Evict oldest slots before overwriting their ring bytes.
        let required_end = self.write_pos + total_advance as u64;
        while let Some(front) = self.entries.front() {
            if required_end.saturating_sub(front.virt_pos) > self.data_capacity as u64 {
                if let Some(evicted) = self.entries.pop_front() {
                    self.evict_station_entry(&evicted);
                }
            } else {
                break;
            }
        }
        self.oldest_pos = self.entries.front().map_or(slot_virt_pos, |e| e.virt_pos);

        if let Some((skip_phys, skip_len)) = need_skip {
            let abs = RING_HEADER_SIZE + skip_phys;
            self.mmap[abs..abs + 4].copy_from_slice(&SLOT_MAGIC_SKIP.to_le_bytes());
            self.mmap[abs + 4..abs + 8].copy_from_slice(&(skip_len as u32).to_le_bytes());
        }

        let seq = self.next_seq;
        let start_time = hdr.start_time;
        let end_time = hdr.end_time();
        let data_type = hdr.v2.as_ref().map(|v| v.data_quality).unwrap_or('D');
        let station_id = format!("{}_{}", hdr.source_id.network(), hdr.source_id.station());

        let slot_abs = RING_HEADER_SIZE + slot_phys_off;
        // 1. Mark slot as WRITING before writing payload/header fields.
        self.mmap[slot_abs..slot_abs + 4].copy_from_slice(&SLOT_MAGIC_WRITING.to_le_bytes());
        fence(Ordering::Release);

        let crc = compute_slot_crc(
            seq,
            start_time.as_nanos(),
            end_time.as_nanos(),
            record_len as u32,
            raw,
        );

        self.mmap[slot_abs + 4..slot_abs + 8].copy_from_slice(&(record_len as u32).to_le_bytes());
        self.mmap[slot_abs + 8..slot_abs + 16].copy_from_slice(&seq.to_le_bytes());
        self.mmap[slot_abs + 16..slot_abs + 24]
            .copy_from_slice(&start_time.as_nanos().to_le_bytes());
        self.mmap[slot_abs + 24..slot_abs + 32].copy_from_slice(&end_time.as_nanos().to_le_bytes());
        self.mmap[slot_abs + 32..slot_abs + 36].copy_from_slice(&crc.to_le_bytes());
        self.mmap[slot_abs + 36] = hdr.format_version;
        self.mmap[slot_abs + 37] = data_type as u8;
        self.mmap[slot_abs + 38..slot_abs + 40].fill(0);

        let payload_start = slot_abs + SLOT_HEADER_SIZE;
        let payload_end = payload_start + record_len;
        let aligned_end = slot_abs + aligned_len;
        self.mmap[payload_start..payload_end].copy_from_slice(raw);
        if aligned_end > payload_end {
            self.mmap[payload_end..aligned_end].fill(0);
        }

        // 2. Commit slot magic after all payload and checksum bytes are written.
        fence(Ordering::Release);
        self.mmap[slot_abs..slot_abs + 4].copy_from_slice(&SLOT_MAGIC_PKCR.to_le_bytes());

        self.write_pos = required_end;
        self.next_seq = seq + 1;

        let entry = RingIndexEntry {
            seq,
            virt_pos: slot_virt_pos,
            record_len: record_len as u32,
            mseed_version: hdr.format_version,
            data_type,
            stream: self.streams.intern(&hdr.source_id),
            start_time,
            end_time,
        };

        self.entries.push_back(entry);
        self.record_station_entry(&entry);

        Ok(RingPacket {
            seq,
            mseed_version: hdr.format_version,
            data_type,
            source_id: hdr.source_id,
            station_id,
            start_time,
            end_time,
            raw: raw.to_vec(),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_next_seq(&mut self, seq: u64) {
        self.next_seq = seq;
    }

    /// Resolve a SeedLink v3 24-bit wire sequence number to the corresponding 64-bit [`Sequence`](u64)
    /// inside the ringbuffer window.
    pub fn resolve_v3_start_seq(&self, req_v3_seq: u32) -> u64 {
        let Some(oldest) = self.entries.front().map(|e| e.seq) else {
            return self.next_seq;
        };
        if v3_wire_seq(self.next_seq) == req_v3_seq {
            return self.next_seq;
        }
        // Scan newest-to-oldest so any recent wrapped sequence matches first.
        for entry in self.entries.iter().rev() {
            if v3_wire_seq(entry.seq) == req_v3_seq {
                return entry.seq;
            }
        }
        oldest
    }

    /// Read up to `limit` packets starting at `start_seq`, returning `(packets, next_cursor_seq)`.
    pub fn read_from(&self, start_seq: u64, limit: usize) -> (Vec<RingPacket>, u64) {
        self.read_from_filtered(start_seq, limit, limit, |_| true)
    }

    /// Read up to `limit` packets that `keep` accepts, scanning at most `scan_limit` index entries
    /// from `start_seq`. `keep` runs under the caller's ring lock and only accepted entries'
    /// payloads are copied. The cursor moves past every scanned entry, accepted or not.
    pub fn read_from_filtered(
        &self,
        start_seq: u64,
        limit: usize,
        scan_limit: usize,
        mut keep: impl FnMut(&RingEntryView<'_>) -> bool,
    ) -> (Vec<RingPacket>, u64) {
        let Some(first) = self.entries.front() else {
            return (Vec::new(), self.next_seq);
        };
        let effective_start = start_seq.max(first.seq);
        if effective_start >= self.next_seq {
            return (Vec::new(), self.next_seq);
        }
        let start_idx = (effective_start - first.seq) as usize;
        let mut out = Vec::new();
        let mut cursor = effective_start;
        for entry in self.entries.iter().skip(start_idx).take(scan_limit) {
            if out.len() >= limit {
                break;
            }
            cursor = entry.seq + 1;
            let meta = self.streams.get(entry.stream);
            let view = RingEntryView {
                seq: entry.seq,
                start_time: entry.start_time,
                end_time: entry.end_time,
                station_id: &meta.station_id,
                source_id: &meta.source_id,
                data_type: entry.data_type,
            };
            if !keep(&view) {
                continue;
            }
            let abs = RING_HEADER_SIZE + self.phys_of(entry) + SLOT_HEADER_SIZE;
            let raw = self.mmap[abs..abs + entry.record_len as usize].to_vec();
            out.push(RingPacket {
                seq: entry.seq,
                mseed_version: entry.mseed_version,
                data_type: entry.data_type,
                source_id: (*meta.source_id).clone(),
                station_id: meta.station_id.clone(),
                start_time: entry.start_time,
                end_time: entry.end_time,
                raw,
            });
        }
        (out, cursor)
    }

    /// Physical ring offset of an entry's slot, derived from its virtual position.
    fn phys_of(&self, e: &RingIndexEntry) -> usize {
        (e.virt_pos % self.data_capacity as u64) as usize
    }

    /// Interned stream identity count; ids are per-instance and rebuilt on open.
    #[cfg(test)]
    fn interned_stream_count(&self) -> usize {
        self.streams.len()
    }

    /// Bytes held by the ring index (`entries` buffer, not its live-entry count).
    #[doc(hidden)]
    pub fn index_heap_bytes(&self) -> usize {
        self.entries.capacity() * std::mem::size_of::<RingIndexEntry>()
    }

    /// Bytes held by the per-stream window deques.
    #[doc(hidden)]
    pub fn stream_window_heap_bytes(&self) -> usize {
        self.stream_windows
            .values()
            .map(|w| {
                w.seqs.capacity() * std::mem::size_of::<u64>()
                    + w.min_start.capacity() * std::mem::size_of::<(u64, NsTime)>()
                    + w.max_end.capacity() * std::mem::size_of::<(u64, NsTime)>()
            })
            .sum()
    }

    /// Flush newly dirtied mmap ranges asynchronously during periodic checkpoints.
    pub fn flush(&mut self) -> Result<(), RingError> {
        if self.write_pos == self.last_flushed_write_pos && !self.header_dirty {
            return Ok(());
        }

        if self.header_dirty {
            self.mmap
                .flush_async_range(0, 64)
                .map_err(|source| RingError::Io {
                    path: self.path.clone(),
                    source,
                })?;
            self.header_dirty = false;
        }

        let dirty_bytes = self.write_pos.saturating_sub(self.last_flushed_write_pos);
        if dirty_bytes > 0 {
            let cap = self.data_capacity as u64;
            if dirty_bytes >= cap {
                self.mmap
                    .flush_async_range(RING_HEADER_SIZE, self.data_capacity)
                    .map_err(|source| RingError::Io {
                        path: self.path.clone(),
                        source,
                    })?;
            } else {
                let start_off = (self.last_flushed_write_pos % cap) as usize;
                let dirty_len = dirty_bytes as usize;
                let end_in_ring = start_off + dirty_len;
                if end_in_ring <= self.data_capacity {
                    self.mmap
                        .flush_async_range(RING_HEADER_SIZE + start_off, dirty_len)
                        .map_err(|source| RingError::Io {
                            path: self.path.clone(),
                            source,
                        })?;
                } else {
                    let tail_len = self.data_capacity - start_off;
                    let head_len = dirty_len - tail_len;
                    self.mmap
                        .flush_async_range(RING_HEADER_SIZE + start_off, tail_len)
                        .map_err(|source| RingError::Io {
                            path: self.path.clone(),
                            source,
                        })?;
                    self.mmap
                        .flush_async_range(RING_HEADER_SIZE, head_len)
                        .map_err(|source| RingError::Io {
                            path: self.path.clone(),
                            source,
                        })?;
                }
            }
            self.last_flushed_write_pos = self.write_pos;
        }

        Ok(())
    }

    /// Persist clean-shutdown header (`FLAG_CLEAN`) and synchronously flush written `ring.bin` range.
    pub fn graceful_shutdown(&mut self) -> Result<(), RingError> {
        if self.write_pos > 0 {
            let flush_len = if self.write_pos >= self.data_capacity as u64 {
                self.data_capacity
            } else {
                self.write_pos as usize
            };
            self.mmap
                .flush_range(RING_HEADER_SIZE, flush_len)
                .map_err(|source| RingError::Io {
                    path: self.path.clone(),
                    source,
                })?;
        }
        self.write_header_sync(FLAG_CLEAN)?;
        self.last_flushed_write_pos = self.write_pos;
        self.header_dirty = false;
        self.header_is_clean = true;
        Ok(())
    }

    fn write_header_bytes(&mut self, flags: u32) {
        self.generation = self.generation.saturating_add(1);
        let mut hdr = [0u8; 60];
        hdr[0..8].copy_from_slice(&RING_MAGIC);
        hdr[8..12].copy_from_slice(&RING_VERSION.to_le_bytes());
        hdr[12..16].copy_from_slice(&flags.to_le_bytes());
        hdr[16..24].copy_from_slice(&(self.data_capacity as u64).to_le_bytes());
        hdr[24..32].copy_from_slice(&self.write_pos.to_le_bytes());
        hdr[32..40].copy_from_slice(&self.oldest_pos.to_le_bytes());
        hdr[40..48].copy_from_slice(&self.next_seq.to_le_bytes());
        hdr[48..56].copy_from_slice(&self.generation.to_le_bytes());
        let crc = crc32c(&hdr[..56], 0);
        hdr[56..60].copy_from_slice(&crc.to_le_bytes());

        self.mmap[..60].copy_from_slice(&hdr);
    }

    fn write_header_sync(&mut self, flags: u32) -> Result<(), RingError> {
        self.write_header_bytes(flags);
        self.mmap
            .flush_range(0, 64)
            .map_err(|source| RingError::Io {
                path: self.path.clone(),
                source,
            })
    }

    fn read_epoch_bytes(&self) -> Option<u64> {
        let raw: [u8; 8] = self.mmap[EPOCH_OFFSET..EPOCH_OFFSET + 8].try_into().ok()?;
        let stored_crc = u32::from_le_bytes(
            self.mmap[EPOCH_OFFSET + 8..EPOCH_OFFSET + 12]
                .try_into()
                .ok()?,
        );
        let epoch = u64::from_le_bytes(raw);
        (epoch != 0 && crc32c(&raw, 0) == stored_crc).then_some(epoch)
    }

    fn write_epoch_bytes(&mut self) {
        let raw = self.epoch.to_le_bytes();
        self.mmap[EPOCH_OFFSET..EPOCH_OFFSET + 8].copy_from_slice(&raw);
        self.mmap[EPOCH_OFFSET + 8..EPOCH_OFFSET + 12]
            .copy_from_slice(&crc32c(&raw, 0).to_le_bytes());
    }

    fn load_or_recover(&mut self) -> Result<(), RingError> {
        let stored_epoch = self.read_epoch_bytes();
        self.epoch = stored_epoch.unwrap_or_else(new_epoch);
        if stored_epoch.is_none() {
            self.write_epoch_bytes();
        }
        let valid_clean_header = self.try_read_clean_header();
        if let Some((hdr_cap, write_pos, oldest_pos, next_seq, generation)) = valid_clean_header
            && hdr_cap == self.data_capacity
            && self.try_fast_walk(oldest_pos, write_pos, next_seq)
        {
            self.write_pos = write_pos;
            self.oldest_pos = oldest_pos;
            self.next_seq = next_seq;
            self.generation = generation;
            self.last_flushed_write_pos = write_pos;
            self.header_dirty = false;
            self.header_is_clean = true;
            self.recovered_from_scan = false;
            return Ok(());
        }

        // Crash recovery or resized file: scan the entire data region and rebuild indices.
        self.scan_recover()?;
        if self.next_seq == 1 {
            // No packet survived: sequences restart at 1, so clients must not trust old watermarks.
            self.epoch = new_epoch();
            self.write_epoch_bytes();
        }
        self.recovered_from_scan = true;
        self.last_flushed_write_pos = self.write_pos;
        self.header_is_clean = false;
        self.write_header_bytes(FLAG_DIRTY);
        self.mmap
            .flush_async_range(0, 64)
            .map_err(|source| RingError::Io {
                path: self.path.clone(),
                source,
            })?;
        self.header_dirty = false;
        Ok(())
    }

    fn try_read_clean_header(&self) -> Option<(usize, u64, u64, u64, u64)> {
        if self.mmap.len() < RING_HEADER_SIZE {
            return None;
        }
        if self.mmap[0..8] != RING_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(self.mmap[8..12].try_into().ok()?);
        let flags = u32::from_le_bytes(self.mmap[12..16].try_into().ok()?);
        if version != RING_VERSION || flags != FLAG_CLEAN {
            return None;
        }
        let stored_crc = u32::from_le_bytes(self.mmap[56..60].try_into().ok()?);
        if crc32c(&self.mmap[..56], 0) != stored_crc {
            return None;
        }
        let data_cap = u64::from_le_bytes(self.mmap[16..24].try_into().ok()?) as usize;
        let write_pos = u64::from_le_bytes(self.mmap[24..32].try_into().ok()?);
        let oldest_pos = u64::from_le_bytes(self.mmap[32..40].try_into().ok()?);
        let next_seq = u64::from_le_bytes(self.mmap[40..48].try_into().ok()?);
        let generation = u64::from_le_bytes(self.mmap[48..56].try_into().ok()?);
        if write_pos < oldest_pos || write_pos - oldest_pos > data_cap as u64 || next_seq == 0 {
            return None;
        }
        Some((data_cap, write_pos, oldest_pos, next_seq, generation))
    }

    fn try_fast_walk(&mut self, oldest_pos: u64, write_pos: u64, expected_next_seq: u64) -> bool {
        self.entries.clear();
        self.stations.clear();
        self.stream_windows.clear();

        let mut pos = oldest_pos;
        let mut expected_seq: Option<u64> = None;

        while pos < write_pos {
            let phys_off = (pos % self.data_capacity as u64) as usize;
            let abs = RING_HEADER_SIZE + phys_off;
            if phys_off + 8 > self.data_capacity {
                return false;
            }
            let magic = u32::from_le_bytes([
                self.mmap[abs],
                self.mmap[abs + 1],
                self.mmap[abs + 2],
                self.mmap[abs + 3],
            ]);
            if magic == SLOT_MAGIC_SKIP {
                let skip_len = u32::from_le_bytes([
                    self.mmap[abs + 4],
                    self.mmap[abs + 5],
                    self.mmap[abs + 6],
                    self.mmap[abs + 7],
                ]) as usize;
                if skip_len < 8 || phys_off + skip_len > self.data_capacity {
                    return false;
                }
                pos += skip_len as u64;
                continue;
            }
            if magic != SLOT_MAGIC_PKCR {
                return false;
            }
            let Some((mut entry, sid)) = self.validate_slot_at(phys_off, pos) else {
                return false;
            };
            if let Some(exp) = expected_seq
                && entry.seq != exp
            {
                return false;
            }
            expected_seq = Some(entry.seq + 1);
            pos += aligned_len_of(entry.record_len) as u64;
            entry.stream = self.streams.intern(&sid);
            self.record_station_entry(&entry);
            self.entries.push_back(entry);
        }

        if pos != write_pos {
            return false;
        }
        if let Some(last) = self.entries.back()
            && last.seq + 1 != expected_next_seq
        {
            return false;
        }

        // Guard against power-loss stale FLAG_CLEAN header where appended data pages
        // beyond `write_pos` reached disk before header page 0 (`FLAG_DIRTY`).
        let mut probe_pos = write_pos;
        let mut probe_off = (probe_pos % self.data_capacity as u64) as usize;
        if probe_off + 8 <= self.data_capacity {
            let mut probe_abs = RING_HEADER_SIZE + probe_off;
            let mut magic = u32::from_le_bytes([
                self.mmap[probe_abs],
                self.mmap[probe_abs + 1],
                self.mmap[probe_abs + 2],
                self.mmap[probe_abs + 3],
            ]);
            if magic == SLOT_MAGIC_SKIP {
                let skip_len = u32::from_le_bytes([
                    self.mmap[probe_abs + 4],
                    self.mmap[probe_abs + 5],
                    self.mmap[probe_abs + 6],
                    self.mmap[probe_abs + 7],
                ]) as usize;
                if skip_len >= 8 && probe_off + skip_len <= self.data_capacity {
                    probe_pos += skip_len as u64;
                    probe_off = (probe_pos % self.data_capacity as u64) as usize;
                    if probe_off + 8 <= self.data_capacity {
                        probe_abs = RING_HEADER_SIZE + probe_off;
                        magic = u32::from_le_bytes([
                            self.mmap[probe_abs],
                            self.mmap[probe_abs + 1],
                            self.mmap[probe_abs + 2],
                            self.mmap[probe_abs + 3],
                        ]);
                    }
                }
            }
            if magic == SLOT_MAGIC_WRITING {
                return false;
            }
            if magic == SLOT_MAGIC_PKCR
                && let Some((extra, _)) = self.validate_slot_at(probe_off, probe_pos)
                && extra.seq == expected_next_seq
            {
                return false;
            }
        }
        true
    }

    fn scan_recover(&mut self) -> Result<(), RingError> {
        self.entries.clear();
        self.stations.clear();
        self.stream_windows.clear();

        let mut found: Vec<(RingIndexEntry, usize)> = Vec::new();
        let mut phys_off = 0usize;

        while phys_off + 8 <= self.data_capacity {
            let abs = RING_HEADER_SIZE + phys_off;
            let magic = u32::from_le_bytes([
                self.mmap[abs],
                self.mmap[abs + 1],
                self.mmap[abs + 2],
                self.mmap[abs + 3],
            ]);
            if magic == SLOT_MAGIC_SKIP {
                let skip_len = u32::from_le_bytes([
                    self.mmap[abs + 4],
                    self.mmap[abs + 5],
                    self.mmap[abs + 6],
                    self.mmap[abs + 7],
                ]) as usize;
                if skip_len >= 8
                    && skip_len.is_multiple_of(8)
                    && phys_off + skip_len <= self.data_capacity
                {
                    phys_off += skip_len;
                    continue;
                }
                phys_off += 8;
                continue;
            }
            if magic == SLOT_MAGIC_PKCR
                && phys_off + SLOT_HEADER_SIZE <= self.data_capacity
                && let Some((mut entry, sid)) = self.validate_slot_at(phys_off, 0)
            {
                let step = aligned_len_of(entry.record_len);
                entry.stream = self.streams.intern(&sid);
                found.push((entry, phys_off));
                phys_off += step;
                continue;
            }
            phys_off += 8;
        }

        if found.is_empty() {
            self.write_pos = 0;
            self.oldest_pos = 0;
            self.next_seq = 1;
            return Ok(());
        }

        // Sort descending by monotonic sequence and keep the newest contiguous run.
        found.sort_by_key(|(a, _)| std::cmp::Reverse(a.seq));
        let mut contiguous = Vec::new();
        let mut expected_seq = found[0].0.seq;
        for slot in found {
            if slot.0.seq == expected_seq {
                contiguous.push(slot);
                if expected_seq == 0 {
                    break;
                }
                expected_seq -= 1;
            } else if slot.0.seq < expected_seq {
                break;
            }
        }
        contiguous.reverse();

        // Reconstruct virtual coordinates preserving wrap-around distances.
        let first_phys = contiguous[0].1 as u64;
        let mut base = 0u64;
        let mut prev_phys = contiguous[0].1;
        for (entry, phys) in &mut contiguous {
            if *phys < prev_phys {
                base += self.data_capacity as u64;
            }
            entry.virt_pos = base + *phys as u64;
            prev_phys = *phys;
        }

        let (last, _) = &contiguous[contiguous.len() - 1];
        self.oldest_pos = first_phys;
        self.write_pos = last.virt_pos + aligned_len_of(last.record_len) as u64;
        self.next_seq = last.seq + 1;

        for (entry, _) in contiguous {
            self.record_station_entry(&entry);
            self.entries.push_back(entry);
        }

        Ok(())
    }

    fn validate_slot_at(
        &self,
        phys_off: usize,
        virt_pos: u64,
    ) -> Option<(RingIndexEntry, SourceId)> {
        if phys_off + SLOT_HEADER_SIZE > self.data_capacity {
            return None;
        }
        let abs = RING_HEADER_SIZE + phys_off;
        let record_len = u32::from_le_bytes(self.mmap[abs + 4..abs + 8].try_into().ok()?);
        if !(40..=10_485_760).contains(&record_len) {
            return None;
        }
        let aligned_len = aligned_len_of(record_len);
        if phys_off + aligned_len > self.data_capacity {
            return None;
        }

        let seq = u64::from_le_bytes(self.mmap[abs + 8..abs + 16].try_into().ok()?);
        if seq == 0 || seq >= SL_ALL_DATA_SEQUENCE {
            return None;
        }
        let start_ns = i64::from_le_bytes(self.mmap[abs + 16..abs + 24].try_into().ok()?);
        let end_ns = i64::from_le_bytes(self.mmap[abs + 24..abs + 32].try_into().ok()?);
        let stored_crc = u32::from_le_bytes(self.mmap[abs + 32..abs + 36].try_into().ok()?);
        let payload =
            &self.mmap[abs + SLOT_HEADER_SIZE..abs + SLOT_HEADER_SIZE + record_len as usize];
        let computed_crc = compute_slot_crc(seq, start_ns, end_ns, record_len, payload);
        if stored_crc != computed_crc {
            return None;
        }

        let hdr = parse_header(payload).ok()?;
        let data_type = hdr.v2.as_ref().map(|v| v.data_quality).unwrap_or('D');

        let entry = RingIndexEntry {
            seq,
            virt_pos,
            record_len,
            mseed_version: hdr.format_version,
            data_type,
            stream: StreamId(0), // filled by the caller after interning
            start_time: NsTime(start_ns),
            end_time: NsTime(end_ns),
        };
        Some((entry, hdr.source_id))
    }

    fn record_station_entry(&mut self, entry: &RingIndexEntry) {
        let meta = &self.streams.metas[entry.stream.0 as usize];
        update_station_stats(&mut self.stations, meta, entry);
        let win = self
            .stream_windows
            .entry((entry.stream, entry.data_type))
            .or_default();
        win.seqs.push_back(entry.seq);
        while let Some(&(_, t)) = win.min_start.back() {
            if t >= entry.start_time {
                win.min_start.pop_back();
            } else {
                break;
            }
        }
        win.min_start.push_back((entry.seq, entry.start_time));
        while let Some(&(_, t)) = win.max_end.back() {
            if t <= entry.end_time {
                win.max_end.pop_back();
            } else {
                break;
            }
        }
        win.max_end.push_back((entry.seq, entry.end_time));
    }

    fn evict_station_entry(&mut self, entry: &RingIndexEntry) {
        let meta = &self.streams.metas[entry.stream.0 as usize];
        match self.evicted.get_mut(&meta.station_id) {
            Some(e) => *e = (entry.seq, e.1 + 1),
            None => {
                self.evicted.insert(meta.station_id.clone(), (entry.seq, 1));
            }
        }
        let loc = meta.source_id.location().to_string();
        let cha = meta.source_id.channel_code();
        let wkey = (entry.stream, entry.data_type);
        let skey = (loc, cha, entry.data_type);

        let mut stream_empty = false;
        let mut next_stream_stats = None;
        if let Some(win) = self.stream_windows.get_mut(&wkey) {
            if win.seqs.front().copied() == Some(entry.seq) {
                win.seqs.pop_front();
            }
            if win.min_start.front().is_some_and(|&(s, _)| s == entry.seq) {
                win.min_start.pop_front();
            }
            if win.max_end.front().is_some_and(|&(s, _)| s == entry.seq) {
                win.max_end.pop_front();
            }
            if let (Some(&b_seq), Some(&e_seq), Some(&(_, b_time)), Some(&(_, e_time))) = (
                win.seqs.front(),
                win.seqs.back(),
                win.min_start.front(),
                win.max_end.front(),
            ) {
                next_stream_stats = Some((b_seq, e_seq, b_time, e_time, win.seqs.len() as u64));
            } else {
                stream_empty = true;
            }
        }
        if stream_empty {
            self.stream_windows.remove(&wkey);
        }

        let mut remove_station = false;
        if let Some(st) = self.stations.get_mut(&meta.station_id) {
            if stream_empty {
                st.streams.remove(&skey);
            } else if let Some((b_seq, e_seq, b_time, e_time, count)) = next_stream_stats
                && let Some(stream) = st.streams.get_mut(&skey)
            {
                stream.begin_seq = b_seq;
                stream.end_seq = e_seq;
                stream.begin_time = b_time;
                stream.end_time = e_time;
                stream.packet_count = count;
            }

            if st.streams.is_empty() {
                remove_station = true;
            } else if st.begin_seq == entry.seq {
                st.begin_seq = st.streams.values().map(|s| s.begin_seq).min().unwrap_or(0);
            }
        }
        if remove_station {
            self.stations.remove(&meta.station_id);
        }
    }
}

fn aligned_len_of(record_len: u32) -> usize {
    (SLOT_HEADER_SIZE + record_len as usize + 7) & !7
}

fn compute_slot_crc(seq: u64, start_ns: i64, end_ns: i64, record_len: u32, payload: &[u8]) -> u32 {
    let mut buf = Vec::with_capacity(28 + payload.len());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&start_ns.to_le_bytes());
    buf.extend_from_slice(&end_ns.to_le_bytes());
    buf.extend_from_slice(&record_len.to_le_bytes());
    buf.extend_from_slice(payload);
    crc32c(&buf, 0)
}

fn update_station_stats(
    stations: &mut BTreeMap<String, StationRingStats>,
    meta: &StreamMeta,
    entry: &RingIndexEntry,
) {
    let st = stations
        .entry(meta.station_id.clone())
        .or_insert_with(|| StationRingStats {
            station_id: meta.station_id.clone(),
            network: meta.source_id.network().to_string(),
            station: meta.source_id.station().to_string(),
            begin_seq: entry.seq,
            end_seq: entry.seq,
            streams: BTreeMap::new(),
        });
    st.begin_seq = st.begin_seq.min(entry.seq);
    st.end_seq = st.end_seq.max(entry.seq);

    let key = (
        meta.source_id.location().to_string(),
        meta.source_id.channel_code(),
        entry.data_type,
    );
    let stream = st.streams.entry(key).or_insert_with(|| StreamRingStats {
        location: meta.source_id.location().to_string(),
        channel: meta.source_id.channel_code(),
        data_type: entry.data_type,
        mseed_version: entry.mseed_version,
        begin_time: entry.start_time,
        end_time: entry.end_time,
        begin_seq: entry.seq,
        end_seq: entry.seq,
        packet_count: 0,
    });
    stream.mseed_version = entry.mseed_version;
    stream.begin_time = stream.begin_time.min(entry.start_time);
    stream.end_time = stream.end_time.max(entry.end_time);
    stream.begin_seq = stream.begin_seq.min(entry.seq);
    stream.end_seq = stream.end_seq.max(entry.seq);
    stream.packet_count = stream.packet_count.saturating_add(1);
}

/// Random non-zero ring identity. `RandomState` is seeded from the OS, so no RNG dependency is needed;
/// the clock and pid are mixed in as a fallback for platforms where it is weak.
fn new_epoch() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u32(std::process::id());
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.finish().max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crust_mseed::{Encoding, PackOptions, SampleSlice, pack_v2, pack_v3, parse_header};
    use tempfile::TempDir;

    #[test]
    fn v3_24bit_sequence_resolution_across_ffffff_wraparound() {
        let dir = TempDir::new().unwrap();
        let mut rb = RingBuffer::open_or_create(dir.path().join("wrap.bin"), 32 * 1024).unwrap();
        rb.next_seq = 0x00FF_FFFE;

        let sid = SourceId::from_nslc("XX", "WRAP", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let rec = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        for _ in 0..4 {
            rb.append(&rec).unwrap();
        }
        // Buffer holds: 0x00FF_FFFE, 0x00FF_FFFF, 0x0100_0000, 0x0100_0001; next_seq = 0x0100_0002
        assert_eq!(rb.resolve_v3_start_seq(0x00FF_FFFE), 0x00FF_FFFE);
        assert_eq!(rb.resolve_v3_start_seq(0x00FF_FFFF), 0x00FF_FFFF);
        assert_eq!(rb.resolve_v3_start_seq(0x0000_0000), 0x0100_0000);
        assert_eq!(rb.resolve_v3_start_seq(0x0000_0001), 0x0100_0001);
        assert_eq!(rb.resolve_v3_start_seq(0x0000_0002), 0x0100_0002);
    }

    #[test]
    fn resolve_v3_start_seq_zero_resumes_at_wrap_point() {
        let dir = TempDir::new().unwrap();
        let mut rb =
            RingBuffer::open_or_create(dir.path().join("wrap_zero.bin"), 32 * 1024).unwrap();
        rb.next_seq = 0x00FF_FFFE;

        let sid = SourceId::from_nslc("XX", "WRAP", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let rec = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        // Ring holds 0x00FF_FFFE only: nothing has wire seq 0 yet, so fall back to oldest.
        rb.append(&rec).unwrap();
        assert_eq!(rb.resolve_v3_start_seq(0), 0x00FF_FFFE);

        // next_seq == 0x0100_0000: a client that got FFFFFF is caught up, not due a replay.
        rb.append(&rec).unwrap();
        assert_eq!(rb.resolve_v3_start_seq(0), 0x0100_0000);

        // Ring now spans the wrap: resume at the post-wrap packet.
        rb.append(&rec).unwrap();
        rb.append(&rec).unwrap();
        assert_eq!(rb.resolve_v3_start_seq(0), 0x0100_0000);
    }

    #[test]
    fn stale_flag_clean_header_recovers_post_write_pos_records_via_scan() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("stale_clean.bin");

        let sid = SourceId::from_nslc("XX", "CLN", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let rec = pack_v2(&opts, SampleSlice::I32(&[10, 20, 30]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.append(&rec).unwrap();
            rb.graceful_shutdown().unwrap();
        }

        // Snapshot clean 64-byte header (FLAG_CLEAN at write_pos = W, next_seq = 3).
        let clean_header = std::fs::read(&path).unwrap()[..RING_HEADER_SIZE].to_vec();

        // Append a third record (seq = 3), then overwrite page 0 header with the stale
        // clean header to simulate power loss where data pages flushed before page 0.
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            assert!(!rb.recovered_from_scan());
            let pkt = rb.append(&rec).unwrap();
            assert_eq!(pkt.seq, 3);
            rb.mmap[..RING_HEADER_SIZE].copy_from_slice(&clean_header);
            rb.mmap.flush().unwrap();
        }

        let reopened = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(
            reopened.recovered_from_scan(),
            "stale FLAG_CLEAN header with committed slot at write_pos must fall back to scan_recover"
        );
        assert_eq!(reopened.len(), 3);
        assert_eq!(reopened.newest_seq(), Some(3));
    }

    fn epoch_test_record() -> Vec<u8> {
        let sid = SourceId::from_nslc("XX", "EPO", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 3, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    #[test]
    fn epoch_is_stable_across_reopen_and_crash_recovery() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_stable.bin");
        let rec = epoch_test_record();

        let epoch = {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.graceful_shutdown().unwrap();
            rb.epoch()
        };
        assert_ne!(epoch, 0);

        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            assert!(!rb.recovered_from_scan());
            assert_eq!(rb.epoch(), epoch);
            // Dropped without graceful_shutdown: header stays FLAG_DIRTY.
            rb.append(&rec).unwrap();
        }
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.epoch(), epoch);
        assert_eq!(rb.len(), 2);
    }

    #[test]
    fn epoch_changes_when_ring_is_recreated() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_recreate.bin");
        let first = RingBuffer::open_or_create(&path, 32 * 1024)
            .unwrap()
            .epoch();
        std::fs::remove_file(&path).unwrap();
        let second = RingBuffer::open_or_create(&path, 32 * 1024)
            .unwrap()
            .epoch();
        assert_ne!(first, second);
    }

    #[test]
    fn legacy_ring_without_epoch_is_accepted_and_given_one() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_legacy.bin");
        let rec = epoch_test_record();
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.graceful_shutdown().unwrap();
            // An old binary never wrote bytes 64..76.
            rb.mmap[64..76].fill(0);
            rb.mmap.flush().unwrap();
        }
        let epoch = {
            let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            assert!(!rb.recovered_from_scan(), "header CRC covers 0..56 only");
            assert_eq!(rb.len(), 1);
            assert_ne!(rb.epoch(), 0);
            rb.epoch()
        };
        // Persisted immediately: a crash right after the first open must not change it again.
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert_eq!(rb.epoch(), epoch);
    }

    #[test]
    fn single_packet_survives_clean_shutdown_and_reopen() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("single_pkt.bin");

        let sid = SourceId::from_nslc("XX", "ONE", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 2, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let rec = pack_v2(&opts, SampleSlice::I32(&[7, 8, 9]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            let pkt = rb.append(&rec).unwrap();
            assert_eq!(pkt.seq, 1);
            assert_eq!(rb.len(), 1);
            rb.graceful_shutdown().unwrap();
        }

        let reopened = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(!reopened.recovered_from_scan());
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.oldest_seq(), Some(1));
        assert_eq!(reopened.newest_seq(), Some(1));
        let (pkts, next) = reopened.read_from(1, 10);
        assert_eq!(pkts.len(), 1);
        assert_eq!(pkts[0].seq, 1);
        assert_eq!(pkts[0].raw, rec);
        assert_eq!(next, 2);
    }

    #[test]
    fn single_large_packet_evicting_all_prior_entries_survives_clean_restart() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("evict_all.bin");

        let sid = SourceId::from_nslc("XX", "EVICT", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 2, 1, 0, 0, 0, 0).unwrap();

        let mut small_opts = PackOptions::new(sid.clone(), t, 100.0);
        small_opts.encoding = Encoding::Steim2;
        small_opts.record_len = 512;
        let small_rec = pack_v2(&small_opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        let mut big_opts = PackOptions::new(sid, t, 100.0);
        big_opts.encoding = Encoding::Steim2;
        big_opts.record_len = 2048;
        let big_rec = pack_v2(&big_opts, SampleSlice::I32(&[42, 43, 44]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        {
            // 8192-byte ring (4096 header + 4096 data): 4 small records (4 * (40 + 512) = 2208 bytes),
            // leaving 1888 bytes. A 2048-byte record requires 40 + 2048 = 2088 bytes, forcing a wrap
            // skip and evicting all 4 prior entries so `entries` becomes empty before pushing it.
            let mut rb = RingBuffer::open_or_create(&path, 8192).unwrap();
            for _ in 0..4 {
                rb.append(&small_rec).unwrap();
            }
            assert_eq!(rb.len(), 4);

            let pkt = rb.append(&big_rec).unwrap();
            assert_eq!(pkt.seq, 5);
            assert_eq!(rb.len(), 1);
            rb.graceful_shutdown().unwrap();
        }

        let reopened = RingBuffer::open_or_create(&path, 8192).unwrap();
        assert!(!reopened.recovered_from_scan());
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.oldest_seq(), Some(5));
        assert_eq!(reopened.newest_seq(), Some(5));
        let (pkts, next) = reopened.read_from(1, 10);
        assert_eq!(pkts.len(), 1);
        assert_eq!(pkts[0].seq, 5);
        assert_eq!(pkts[0].raw, big_rec);
        assert_eq!(next, 6);
    }

    fn mixed_record(spec: &str, t_sec: u8) -> (Vec<u8>, SourceId, NsTime) {
        // A spec with a FDSN prefix is packed as v3; a legacy NET_STA_LOC_CHA one as v2.
        let is_v3 = spec.starts_with("FDSN:");
        let sid = if is_v3 {
            SourceId::parse(spec).unwrap()
        } else {
            let p: Vec<&str> = spec.split('_').collect();
            SourceId::from_nslc(p[0], p[1], p[2], &p[3..].join("_")).unwrap()
        };
        let t = NsTime::from_ymd_hms_ns(2024, 5, 1, 0, 0, t_sec, 0).unwrap();
        let mut opts = PackOptions::new(sid.clone(), t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let raw = if is_v3 {
            pack_v3(&opts, SampleSlice::I32(&[3, 1, 4]))
                .unwrap()
                .0
                .pop()
                .unwrap()
        } else {
            pack_v2(&opts, SampleSlice::I32(&[3, 1, 4]))
                .unwrap()
                .0
                .pop()
                .unwrap()
        };
        (raw, sid, t)
    }

    #[test]
    fn read_from_roundtrips_ids_mixed_versions() {
        let dir = TempDir::new().unwrap();
        let mut rb = RingBuffer::open_or_create(dir.path().join("mixed.bin"), 64 * 1024).unwrap();
        // v2 and v3, empty and "00" locations, 2 networks.
        let specs = [
            "FDSN:IU_ANMO_00_B_H_Z",
            "FDSN:IU_ANMO__B_H_Z",
            "XX_TEST_00_BHZ",
            "XX_TEST__BHZ",
            "GE_APE_00_H_H_N",
            "GE_APE__H_H_N",
        ];
        let mut expected = Vec::new();
        for (i, spec) in specs.iter().enumerate() {
            let (raw, sid, t) = mixed_record(spec, (i * 5) as u8);
            let hdr = parse_header(&raw).unwrap();
            let pkt = rb.append(&raw).unwrap();
            assert_eq!(pkt.source_id, sid);
            assert_eq!(
                pkt.station_id,
                format!("{}_{}", sid.network(), sid.station())
            );
            assert_eq!(pkt.start_time, t);
            assert_eq!(pkt.end_time, hdr.end_time());
            assert_eq!(pkt.mseed_version, hdr.format_version);
            expected.push((pkt.seq, sid, t, hdr.end_time(), hdr.format_version, raw));
        }
        let oldest = rb.oldest_seq().unwrap();
        let (pkts, _) = rb.read_from(oldest, usize::MAX);
        assert_eq!(pkts.len(), expected.len());
        for (p, (seq, sid, st, et, ver, raw)) in pkts.iter().zip(&expected) {
            assert_eq!(p.seq, *seq);
            assert_eq!(&p.source_id, sid);
            assert_eq!(p.station_id, format!("{}_{}", sid.network(), sid.station()));
            assert_eq!(p.start_time, *st);
            assert_eq!(p.end_time, *et);
            assert_eq!(p.mseed_version, *ver);
            assert_eq!(&p.raw, raw);
        }
    }

    #[test]
    fn index_entry_is_fixed_size_and_copy() {
        fn _c<T: Copy>() {}
        _c::<RingIndexEntry>();
        _c::<StreamId>();
        assert!(
            std::mem::size_of::<RingIndexEntry>() <= 48,
            "RingIndexEntry is {} B",
            std::mem::size_of::<RingIndexEntry>()
        );
    }

    fn station_record(net: &str, sta: &str, cha: &str, t_sec: u8) -> Vec<u8> {
        let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 7, 1, 0, 0, t_sec, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    #[test]
    fn interner_dedups_streams() {
        let (_dir, mut rb) = filtered_test_ring();
        // 3 streams across 2 stations, repeated to 3,000 appends.
        let recs = [
            station_record("XX", "AAA", "BHZ", 1),
            station_record("XX", "AAA", "HHN", 2),
            station_record("YY", "BBB", "BHZ", 3),
        ];
        for k in 0..3000 {
            rb.append(&recs[k % recs.len()]).unwrap();
        }
        assert_eq!(rb.interned_stream_count(), 3);
    }

    #[test]
    fn stream_reappearing_after_full_eviction_reuses_id() {
        let dir = TempDir::new().unwrap();
        // 16 KiB ring: a handful of 512 B slots per revolution.
        let mut rb = RingBuffer::open_or_create(dir.path().join("reuse.bin"), 16 * 1024).unwrap();
        let a = station_record("XX", "REUSE", "BHZ", 1);
        let filler = station_record("ZZ", "FILL", "BHZ", 2);
        rb.append(&a).unwrap();
        let count = rb.interned_stream_count();
        // Evict the A stream completely.
        for _ in 0..60 {
            rb.append(&filler).unwrap();
        }
        assert!(!rb.station_stats().contains_key("XX_REUSE"));
        rb.append(&a).unwrap();
        assert_eq!(rb.interned_stream_count(), count + 1); // only ZZ_FILL was new
        assert!(rb.station_stats().contains_key("XX_REUSE"));
    }

    #[test]
    fn scan_recovery_rebuilds_interner() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("scan_interner.bin");
        let recs = [
            station_record("XX", "SCAN", "BHZ", 1),
            station_record("XX", "SCAN", "HHN", 2),
            station_record("YY", "OTHER", "BHZ", 3),
        ];
        let mut originals = Vec::new();
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            for rec in recs.iter().cycle().take(12) {
                let pkt = rb.append(rec).unwrap();
                originals.push((pkt.seq, pkt.station_id, pkt.raw));
            }
            // Drop without graceful_shutdown: header stays FLAG_DIRTY.
        }
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.interned_stream_count(), 3);
        let oldest = rb.oldest_seq().unwrap();
        let (pkts, _) = rb.read_from(oldest, usize::MAX);
        for p in &pkts {
            let orig = originals
                .iter()
                .find(|(seq, _, _)| *seq == p.seq)
                .expect("seq roundtrip");
            assert_eq!(p.station_id, orig.1);
            assert_eq!(p.raw, orig.2);
        }

        // Clean reopen path: graceful shutdown then reopen (fast walk, not scan).
        drop(rb);
        let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        rb.graceful_shutdown().unwrap();
        drop(rb);
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(!rb.recovered_from_scan());
        assert_eq!(rb.interned_stream_count(), 3);
        let (pkts2, _) = rb.read_from(oldest, usize::MAX);
        assert_eq!(
            pkts2.iter().map(|p| p.seq).collect::<Vec<_>>(),
            pkts.iter().map(|p| p.seq).collect::<Vec<_>>()
        );
    }

    #[test]
    fn phys_off_derived_from_virt_pos_across_skip_wrap() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("derive.bin");
        // 12 KiB data capacity with mixed record sizes forces SKIP slots and several wraps.
        let mut appended = Vec::new();
        {
            let mut rb = RingBuffer::open_or_create(&path, 16 * 1024).unwrap();
            for k in 0..120u8 {
                let reclen = if k % 5 == 0 { 2048 } else { 512 };
                let sid = SourceId::from_nslc("XX", "DER", "00", "BHZ").unwrap();
                let t =
                    NsTime::from_ymd_hms_ns(2024, 8, 1, 0, u8::from(k % 60), k % 60, 0).unwrap();
                let mut opts = PackOptions::new(sid, t, 100.0);
                opts.encoding = Encoding::Steim2;
                opts.record_len = reclen;
                let rec = pack_v2(&opts, SampleSlice::I32(&[k as i32]))
                    .unwrap()
                    .0
                    .pop()
                    .unwrap();
                rb.append(&rec).unwrap();
                appended.push((rb.newest_seq().unwrap(), rec));
            }
            // Live: every retained entry's payload at the derived offset equals the appended bytes.
            let oldest = rb.oldest_seq().unwrap();
            let (pkts, _) = rb.read_from(oldest, usize::MAX);
            for p in &pkts {
                let (_, rec) = appended.iter().find(|(s, _)| *s == p.seq).unwrap();
                assert_eq!(&p.raw, rec, "live seq {}", p.seq);
            }
            // Drop ungracefully so the next open scans and re-derives virt_pos from phys_off.
        }
        let rb = RingBuffer::open_or_create(&path, 16 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        let oldest = rb.oldest_seq().unwrap();
        let (pkts, _) = rb.read_from(oldest, usize::MAX);
        assert!(!pkts.is_empty());
        for p in &pkts {
            let (_, rec) = appended.iter().find(|(s, _)| *s == p.seq).unwrap();
            assert_eq!(&p.raw, rec, "recovered seq {}", p.seq);
        }
    }

    fn filtered_test_record(sta: &str) -> Vec<u8> {
        let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 4, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    fn filtered_test_ring() -> (TempDir, RingBuffer) {
        let dir = TempDir::new().unwrap();
        let rb = RingBuffer::open_or_create(dir.path().join("filtered.bin"), 64 * 1024).unwrap();
        (dir, rb)
    }

    #[test]
    fn filtered_read_returns_only_matching_and_moves_cursor_past_rejected() {
        let (_dir, mut rb) = filtered_test_ring();
        let a = filtered_test_record("A");
        let b = filtered_test_record("B");
        for rec in [&a, &b, &a, &b, &b] {
            rb.append(rec).unwrap();
        }
        let (pkts, cursor) = rb.read_from_filtered(1, 64, 64, |e| e.station_id == "XX_A");
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(cursor, 6);
        let (empty, head_cursor) = rb.read_from_filtered(6, 64, 64, |e| e.station_id == "XX_A");
        assert!(empty.is_empty());
        assert_eq!(head_cursor, 6);
    }

    #[test]
    fn filtered_read_does_not_copy_rejected_payloads() {
        let (_dir, mut rb) = filtered_test_ring();
        let a = filtered_test_record("A");
        let b = filtered_test_record("B");
        for rec in [&a, &b, &a] {
            rb.append(rec).unwrap();
        }
        // Any slice or copy of entry 2 panics: the filter must reject it before the payload copy.
        rb.entries[1].record_len = u32::MAX / 2;
        let (pkts, cursor) = rb.read_from_filtered(1, 64, 64, |e| e.station_id == "XX_A");
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(
            pkts.iter().map(|p| p.raw.clone()).collect::<Vec<_>>(),
            vec![a.clone(), a.clone()]
        );
        assert_eq!(cursor, 4);
    }

    #[test]
    fn filtered_read_scans_at_most_scan_limit_entries() {
        let (_dir, mut rb) = filtered_test_ring();
        let b = filtered_test_record("B");
        let a = filtered_test_record("A");
        for _ in 0..10 {
            rb.append(&b).unwrap();
        }
        rb.append(&a).unwrap();
        let mut calls = 0;
        let (pkts, cursor) = rb.read_from_filtered(1, 64, 4, |e| {
            calls += 1;
            e.station_id == "XX_A"
        });
        assert!(pkts.is_empty());
        assert_eq!(calls, 4);
        assert_eq!(cursor, 5);
        // Third call starting at 9 reaches A (seq 11).
        let (pkts, cursor) = rb.read_from_filtered(9, 64, 4, |e| e.station_id == "XX_A");
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![11]);
        assert_eq!(cursor, 12);
    }

    #[test]
    fn filtered_read_stops_at_limit_without_skipping_unscanned() {
        let (_dir, mut rb) = filtered_test_ring();
        let a = filtered_test_record("A");
        for _ in 0..5 {
            rb.append(&a).unwrap();
        }
        let mut calls = 0;
        let (pkts, cursor) = rb.read_from_filtered(1, 2, 64, |_| {
            calls += 1;
            true
        });
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(cursor, 3);
        assert_eq!(calls, 2);
    }

    #[test]
    fn filtered_read_clamps_evicted_start_and_handles_head() {
        let (_dir, mut rb) = filtered_test_ring();
        let a = filtered_test_record("A");
        // 64 KiB ring, 512 B records: wrap and evict the first entries.
        for _ in 0..200 {
            rb.append(&a).unwrap();
        }
        let oldest = rb.oldest_seq().unwrap();
        let head = rb.next_seq();
        assert!(oldest > 1);
        // A start below oldest reads from oldest.
        let (pkts, _) = rb.read_from_filtered(0, 4, 4, |_| true);
        assert_eq!(pkts.first().map(|p| p.seq), Some(oldest));
        // A start at or past the head reads nothing and returns the head.
        for start in [head, head + 10] {
            let (pkts, cursor) = rb.read_from_filtered(start, 4, 4, |_| true);
            assert!(pkts.is_empty());
            assert_eq!(cursor, head);
        }
        // Keep-all with scan_limit == limit is exactly read_from, including limit 0.
        for (start, limit) in [(oldest, 3), (oldest + 5, 7), (oldest, 0)] {
            let filtered = rb.read_from_filtered(start, limit, limit, |_| true);
            let plain = rb.read_from(start, limit);
            assert_eq!(
                filtered.0.iter().map(|p| p.seq).collect::<Vec<_>>(),
                plain.0.iter().map(|p| p.seq).collect::<Vec<_>>()
            );
            assert_eq!(filtered.1, plain.1);
        }
    }
}
