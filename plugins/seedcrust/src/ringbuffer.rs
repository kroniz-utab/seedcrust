use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crust_mseed::{NsTime, ParseOptions, SourceId, parse_header, parse_header_with_options};
use crust_slink_proto::v3_wire_seq;
use thiserror::Error;

mod segment;

use segment::{
    Meta, SegStream, Segment, SlotHeader, StreamSlots, aligned_len_of, current_boot_id,
    encode_slot, read_meta, segment_path, sidecar_path, walk_slots, write_meta,
};

const MIB: usize = 1024 * 1024;

/// The automatic segment size: a 64th of the budget, so the segment count (and with it the index
/// RAM and the cost of an eviction) stays bounded, within 64..=256 MiB, and at most a quarter of
/// the budget for a small ring.
pub fn auto_segment_bytes(size_bytes: usize) -> usize {
    (size_bytes / 64)
        .clamp(64 * MIB, 256 * MIB)
        .min(size_bytes / 4)
}
/// Offsets within a segment are kept as `u32`.
const MAX_SEGMENT_BYTES: usize = 1 << 30;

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
    #[error("record length {len} exceeds ringbuffer segment capacity {cap}")]
    RecordTooLarge { len: usize, cap: usize },
    #[error("ringbuffer is closed")]
    Closed,
    #[error("ringbuffer sync deadline passed with {left} segments left to sync")]
    SyncDeadline { left: usize },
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
#[derive(Debug, Clone)]
pub(crate) struct StreamMeta {
    pub(crate) source_id: Arc<SourceId>,
    pub(crate) station_id: String,
}

/// Append-only interner of stream identities for one [`RingBuffer`] instance.
/// IDs are process-local and rebuilt on every open.
#[derive(Debug, Clone, Default)]
struct StreamInterner {
    metas: Vec<StreamMeta>,
    /// Keyed by `SourceId` (lookups go through `Arc<SourceId>: Borrow<SourceId>`); the `Arc`
    /// lets the meta share the one allocation instead of cloning the id per stream.
    by_sid: HashMap<Arc<SourceId>, StreamId>,
}

impl StreamInterner {
    fn lookup(&self, sid: &SourceId) -> Option<StreamId> {
        self.by_sid.get(sid).copied()
    }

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

    fn len(&self) -> usize {
        self.metas.len()
    }
}

/// Borrowed view of one record passed to a filtered read, so a filter decides before the
/// payload is copied out.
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

/// Writeback of a segment's new bytes, started outside the ring lock.
pub struct Writeback {
    file: Arc<File>,
    offset: u64,
    len: u64,
    /// First Sequence of the segment, when it is sealed: nothing is written to it any more.
    sealed: Option<u64>,
}

impl Writeback {
    /// Ask the kernel to start writing the range back, without waiting for it; for a sealed
    /// segment also wait until all of it is on disk, and return its first Sequence for
    /// [`RingBuffer::mark_synced`].
    pub fn flush(self) -> io::Result<Option<u64>> {
        self.start()?;
        let Some(first_seq) = self.sealed else {
            return Ok(None);
        };
        self.file.sync_data()?;
        Ok(Some(first_seq))
    }

    fn start(&self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if self.len > 0 {
            use std::os::fd::AsRawFd;
            // SAFETY: the descriptor stays open for the call, which touches no user memory.
            let rc = unsafe {
                libc::sync_file_range(
                    self.file.as_raw_fd(),
                    self.offset as libc::off64_t,
                    self.len as libc::off64_t,
                    libc::SYNC_FILE_RANGE_WRITE,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
}

/// Persistent miniSEED packet log: a directory of fixed-size segment files, oldest deleted first.
pub struct RingBuffer {
    path: PathBuf,
    _lock: File,
    size_bytes: u64,
    segment_bytes: u64,
    /// Oldest first; the last one is open for appends.
    segments: VecDeque<Segment>,
    /// The last segment's file.
    open_file: Option<Arc<File>>,
    open_slots: StreamSlots,
    /// Bytes of the open segment already handed to writeback.
    flushed: u64,
    /// The tail of every sealed segment not yet taken by the flush task.
    sealed_writebacks: Vec<Writeback>,
    total_bytes: u64,
    len: u64,
    next_seq: u64,
    /// Shared with read plans, so copied when a new stream appears while one is alive.
    streams: Arc<StreamInterner>,
    /// First Sequence of the newest evicted segment (`0`: none), for plans that outlive it.
    evicted_upto: Arc<AtomicU64>,
    stations: BTreeMap<String, StationRingStats>,
    /// Per station: (last evicted seq, packets evicted since start). One entry per station; feeds ring-loss reporting only.
    evicted: HashMap<String, (u64, u64)>,
    /// Streams that went back in time, with the Sequence of the last such record: until it is
    /// evicted, their oldest segment is not known to hold their earliest time.
    unordered: HashMap<StreamId, u64>,
    recovered_from_scan: bool,
    /// Set by [`Self::graceful_shutdown`]: an append would invalidate the clean marker.
    closed: bool,
    epoch: u64,
    slot_buf: Vec<u8>,
}

impl RingBuffer {
    /// Open or create the ring directory `path` holding at most `size_bytes` of segments, of
    /// [`auto_segment_bytes`].
    pub fn open_or_create(path: impl AsRef<Path>, size_bytes: usize) -> Result<Self, RingError> {
        Self::open_with_segment_bytes(path, size_bytes, auto_segment_bytes(size_bytes))
    }

    /// [`Self::open_or_create`] with an explicit segment size.
    pub fn open_with_segment_bytes(
        path: impl AsRef<Path>,
        size_bytes: usize,
        segment_bytes: usize,
    ) -> Result<Self, RingError> {
        let path = path.as_ref().to_path_buf();
        if segment_bytes > size_bytes / 2 {
            return Err(RingError::InvalidConfig(format!(
                "ringbuffer size_bytes ({size_bytes}) must be >= 2 * segment_bytes ({segment_bytes})"
            )));
        }
        if !(1024..=MAX_SEGMENT_BYTES).contains(&segment_bytes) {
            return Err(RingError::InvalidConfig(format!(
                "ringbuffer segment_bytes ({segment_bytes}) must be 1024..={MAX_SEGMENT_BYTES}"
            )));
        }
        if path.is_file() {
            return Err(RingError::InvalidConfig(format!(
                "ringbuffer path {} is a file, but it must be a directory (a legacy ring.bin is \
                 not read; point ringbuffer.path at a directory)",
                path.display()
            )));
        }
        let io_err = |source| RingError::Io {
            path: path.clone(),
            source,
        };
        fs::create_dir_all(&path).map_err(io_err)?;

        // Single writer: take the lock before anything is truncated or written, so a losing
        // second instance cannot damage a live ring. Held as long as `_lock`.
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join("lock"))
            .map_err(io_err)?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => RingError::Locked { path: path.clone() },
            TryLockError::Error(source) => io_err(source),
        })?;

        let mut rb = Self {
            path: path.clone(),
            _lock: lock,
            size_bytes: size_bytes as u64,
            segment_bytes: segment_bytes as u64,
            segments: VecDeque::new(),
            open_file: None,
            open_slots: StreamSlots::new(),
            flushed: 0,
            sealed_writebacks: Vec::new(),
            total_bytes: 0,
            len: 0,
            next_seq: 1,
            streams: Arc::default(),
            evicted_upto: Arc::default(),
            stations: BTreeMap::new(),
            evicted: HashMap::new(),
            unordered: HashMap::new(),
            recovered_from_scan: false,
            closed: false,
            epoch: 0,
            slot_buf: Vec::new(),
        };
        rb.load().map_err(io_err)?;
        Ok(rb)
    }

    /// Whether the ring that `m` described is the one just loaded. Not when it is new (or
    /// emptied), or when Sequences already handed out may be reused: clients must then not trust
    /// their old watermarks.
    fn keeps_epoch(&self, m: &Meta, boot_id: &str) -> bool {
        m.epoch != 0
            && self.next_seq >= m.clean_next_seq
            && !(self.recovered_from_scan && self.next_seq == 1)
            && !(self.recovered_from_scan && !same_boot(&m.boot_id, boot_id))
    }

    /// Rebuild the index: sealed segments from their sidecars, the open one by scanning it.
    fn load(&mut self) -> io::Result<()> {
        let mut firsts = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let name = entry?.file_name();
            if let Some(hex) = name.to_str().and_then(|n| n.strip_suffix(".seg"))
                && hex.len() == 16
                && let Ok(first_seq) = u64::from_str_radix(hex, 16)
            {
                firsts.push(first_seq);
            }
        }
        firsts.sort_unstable();

        for (i, &first_seq) in firsts.iter().enumerate() {
            let open = i + 1 == firsts.len();
            let (seg, file) = self.load_segment(first_seq, open)?;
            for s in &seg.streams {
                if add_station_stats(&mut self.stations, self.streams.get(s.id), s) {
                    self.unordered.insert(s.id, seg.last_seq);
                }
            }
            self.total_bytes += seg.bytes;
            self.len += seg.count;
            if open {
                self.next_seq = if seg.count > 0 {
                    seg.last_seq + 1
                } else {
                    seg.first_seq
                };
                self.open_file = Some(Arc::new(file));
            }
            self.segments.push_back(seg);
        }

        // A budget lowered since the last run is applied now, not at the next append.
        while self.total_bytes > self.size_bytes && self.segments.len() > 1 && self.evict_oldest() {
        }

        let meta = read_meta(&self.path);
        let fresh = meta.is_none() && self.segments.is_empty();
        let clean_next_seq = meta.as_ref().map_or(0, |m| m.clean_next_seq);
        self.recovered_from_scan = !fresh && clean_next_seq != self.next_seq;
        // After an unclean stop the earlier run's pages may still be dirty.
        let on_disk = !self.recovered_from_scan;
        self.segments.iter_mut().for_each(|s| s.synced = on_disk);
        let boot_id = current_boot_id();
        self.epoch = match &meta {
            Some(m) if self.keeps_epoch(m, &boot_id) => m.epoch,
            _ => new_epoch(),
        };
        // Durable "running" marker, so any unclean stop is seen as one at the next start.
        let meta = Meta {
            epoch: self.epoch,
            clean_next_seq: 0,
            boot_id,
        };
        write_meta(&self.path, &meta, true)?;
        Ok(())
    }

    /// One segment's index, from its sidecar when it is sealed and has a good one, else by
    /// scanning it. The open one is also trimmed of a torn tail; its file comes back too.
    fn load_segment(&mut self, first_seq: u64, open: bool) -> io::Result<(Segment, File)> {
        let file = OpenOptions::new()
            .read(true)
            .write(open)
            .open(segment_path(&self.path, first_seq))?;
        let file_len = file.metadata()?.len();
        if open {
            // Written again when it is sealed.
            let _ = fs::remove_file(sidecar_path(&self.path, first_seq));
        }
        let streams = Arc::make_mut(&mut self.streams);
        let sidecar = (!open)
            .then(|| Segment::from_sidecar(&self.path, first_seq, file_len, |s| streams.intern(s)))
            .flatten();
        if let Some(seg) = sidecar {
            return Ok((seg, file));
        }
        let (mut seg, slots) = self.scan(&file, first_seq, file_len)?;
        if open {
            // Drop a torn tail so later appends start on clean bytes.
            if seg.bytes < file_len {
                file.set_len(seg.bytes)?;
            }
            self.open_slots = slots;
            self.flushed = seg.bytes;
        } else {
            // Keep the real length: a damaged tail still counts towards the budget.
            seg.bytes = file_len;
            seg.seal();
            self.save_sidecar(&seg);
        }
        Ok((seg, file))
    }

    fn scan(
        &mut self,
        file: &File,
        first_seq: u64,
        file_len: u64,
    ) -> io::Result<(Segment, StreamSlots)> {
        let mut seg = Segment::new(first_seq);
        let mut slots = StreamSlots::new();
        walk_slots(file, 0, file_len, first_seq, |offset, slot, record| {
            if let Some(hdr) = parse_stored(record) {
                let id = intern(&mut self.streams, &hdr.source_id);
                seg.add(&mut slots, offset, record.len(), seg_stream(id, slot));
            }
            true
        })?;
        Ok((seg, slots))
    }

    /// A failed sidecar write only costs a rescan of that segment at the next start.
    fn save_sidecar(&self, seg: &Segment) {
        let sid_of = |id| self.streams.get(id).source_id.to_string();
        if let Err(err) = seg.write_sidecar(&self.path, sid_of) {
            tracing::warn!(segment = seg.first_seq, %err, "ringbuffer sidecar write failed");
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Identity of this ring's sequence space. Changes whenever `next_seq` restarts at 1, after an
    /// unclean stop across a reboot (Sequences already handed out may be lost), and after a
    /// shutdown whose sync failed.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn recovered_from_scan(&self) -> bool {
        self.recovered_from_scan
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
        self.segments.iter().find_map(Segment::first_record_seq)
    }

    pub fn newest_seq(&self) -> Option<u64> {
        let newest = self.segments.iter().rev().find(|s| s.count > 0)?;
        Some(newest.last_seq)
    }

    pub fn len(&self) -> usize {
        self.len as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn station_stats(&self) -> &BTreeMap<String, StationRingStats> {
        &self.stations
    }

    /// Append a raw miniSEED v2 or v3 record, returning its newly assigned 64-bit [`Sequence`](u64).
    pub fn append(&mut self, raw: &[u8]) -> Result<RingPacket, RingError> {
        if self.closed {
            return Err(RingError::Closed);
        }
        let hdr = parse_header(raw)?;
        let aligned = aligned_len_of(raw.len()) as u64;
        if aligned > self.segment_bytes {
            return Err(RingError::RecordTooLarge {
                len: aligned as usize,
                cap: self.segment_bytes as usize,
            });
        }
        // A slot never straddles segments.
        if self
            .segments
            .back()
            .is_none_or(|s| s.bytes + aligned > self.segment_bytes)
        {
            self.rotate()?;
        }
        while self.total_bytes + aligned > self.size_bytes
            && self.segments.len() > 1
            && self.evict_oldest()
        {}

        let slot = SlotHeader {
            seq: self.next_seq,
            start_time: hdr.start_time,
            end_time: hdr.end_time(),
            mseed_version: hdr.format_version,
            data_type: hdr.v2.as_ref().map(|v| v.data_quality).unwrap_or('D'),
        };
        let io_err = |source| RingError::Io {
            path: self.path.clone(),
            source,
        };
        let (Some(file), Some(seg)) = (&self.open_file, self.segments.back_mut()) else {
            return Err(io_err(io::Error::other("no open segment")));
        };
        encode_slot(&mut self.slot_buf, &slot, raw);
        let offset = seg.bytes;
        if let Err(source) = file.write_all_at(&self.slot_buf, offset) {
            let _ = file.set_len(offset);
            return Err(io_err(source));
        }

        let id = intern(&mut self.streams, &hdr.source_id);
        let entry = seg_stream(id, &slot);
        seg.add(&mut self.open_slots, offset, raw.len(), entry);
        if add_station_stats(&mut self.stations, self.streams.get(id), &entry) {
            self.unordered.insert(id, slot.seq);
        }
        self.total_bytes += aligned;
        self.len += 1;
        self.next_seq = slot.seq + 1;

        Ok(RingPacket {
            seq: slot.seq,
            mseed_version: slot.mseed_version,
            data_type: slot.data_type,
            station_id: self.streams.get(id).station_id.clone(),
            source_id: hdr.source_id,
            start_time: slot.start_time,
            end_time: slot.end_time,
            raw: raw.to_vec(),
        })
    }

    /// Seal the open segment and start the next one. No fsync here: it would hold the ring lock
    /// for as long as a busy disk takes.
    fn rotate(&mut self) -> Result<(), RingError> {
        let path = segment_path(&self.path, self.next_seq);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .map_err(|source| RingError::Io { path, source })?;
        let _ = fs::remove_file(sidecar_path(&self.path, self.next_seq));
        // Left for the flush task: starting it here would hold the ring lock on a full disk queue.
        if let Some(first_seq) = self.segments.back().map(|s| s.first_seq)
            && let Some(mut tail) = self.take_open_writeback()
        {
            tail.sealed = Some(first_seq);
            self.sealed_writebacks.push(tail);
        }
        if let Some(mut seg) = self.segments.pop_back() {
            seg.seal();
            // Appended to since load or the last sync: only the flush task may mark it again.
            seg.synced = false;
            self.save_sidecar(&seg);
            self.segments.push_back(seg);
        }
        self.segments.push_back(Segment::new(self.next_seq));
        self.open_file = Some(Arc::new(file));
        self.open_slots.clear();
        self.flushed = 0;
        Ok(())
    }

    /// Delete the oldest segment and take its records out of the stats. `false` when the file could
    /// not be deleted: its records stay counted and the next append tries again.
    fn evict_oldest(&mut self) -> bool {
        let Some(first_seq) = self.segments.front().map(|s| s.first_seq) else {
            return false;
        };
        let path = segment_path(&self.path, first_seq);
        // Set before the unlink, so a plan that finds the file gone also sees the mark.
        self.evicted_upto.store(first_seq, Ordering::Release);
        if let Err(err) = fs::remove_file(&path)
            && err.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %err, "ringbuffer eviction failed");
            return false;
        }
        // A leftover sidecar is never read without its segment.
        let _ = fs::remove_file(sidecar_path(&self.path, first_seq));
        let Some(old) = self.segments.pop_front() else {
            return false;
        };
        self.total_bytes -= old.bytes;
        self.len -= old.count;
        self.sealed_writebacks
            .retain(|w| w.sealed != Some(old.first_seq));

        self.unordered.retain(|_, &mut seq| seq > old.last_seq);
        // A stream whose segments follow each other in time has its earliest record in the first
        // of them: stop at the first segment of each, and keep its end time. Otherwise every
        // segment is looked at, which at 256 segments of 3,900 streams costs milliseconds.
        let in_order = !old
            .streams
            .iter()
            .any(|s| self.unordered.contains_key(&s.id));
        let mut left = Left::new(self.streams.len(), &old.streams);
        for seg in &self.segments {
            seg.streams.iter().for_each(|s| left.merge(s));
            if in_order && left.unresolved == 0 {
                break;
            }
        }

        for s in &old.streams {
            let meta = self.streams.get(s.id);
            let lost = match self.evicted.get_mut(&meta.station_id) {
                Some(lost) => lost,
                None => self.evicted.entry(meta.station_id.clone()).or_default(),
            };
            *lost = (lost.0.max(s.last_seq), lost.1 + s.count);

            let Some(station) = self.stations.get_mut(&meta.station_id) else {
                continue;
            };
            let key = stream_key(meta, s.data_type);
            match left.get(s.id, s.data_type) {
                None => {
                    station.streams.remove(&key);
                }
                Some((begin_seq, begin_time, end_time)) => {
                    if let Some(stream) = station.streams.get_mut(&key) {
                        stream.begin_seq = begin_seq;
                        stream.begin_time = begin_time;
                        if !in_order {
                            stream.end_time = end_time;
                        }
                        stream.packet_count -= s.count;
                    }
                }
            }
        }
        let mut done = None;
        for s in &old.streams {
            let id = &self.streams.get(s.id).station_id;
            // A station's streams usually sit together.
            if done.replace(id) == Some(id) {
                continue;
            }
            if let Some(station) = self.stations.get_mut(id) {
                match station.streams.values().map(|s| s.begin_seq).min() {
                    Some(begin_seq) => station.begin_seq = begin_seq,
                    None => {
                        self.stations.remove(id);
                    }
                }
            }
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn set_next_seq(&mut self, seq: u64) {
        self.next_seq = seq;
    }

    /// Resolve a SeedLink v3 24-bit wire sequence number to the corresponding 64-bit [`Sequence`](u64)
    /// inside the ringbuffer window.
    pub fn resolve_v3_start_seq(&self, req_v3_seq: u32) -> u64 {
        let (Some(oldest), Some(newest)) = (self.oldest_seq(), self.newest_seq()) else {
            return self.next_seq;
        };
        if v3_wire_seq(self.next_seq) == req_v3_seq {
            return self.next_seq;
        }
        if req_v3_seq > 0x00FF_FFFF {
            return oldest;
        }
        // The newest retained Sequence with that wire value, so a recent wrap matches first.
        let back = newest.wrapping_sub(u64::from(req_v3_seq)) & 0x00FF_FFFF;
        [back, back + 0x0100_0000]
            .into_iter()
            .filter_map(|back| newest.checked_sub(back))
            .find(|&seq| self.retains(seq))
            .unwrap_or(oldest)
    }

    /// Whether a segment's Sequence range covers `seq`.
    /// shortcut: a hole inside one segment (slots lost in a crash) is not seen; reading then
    /// starts at the next record, which is what a client resuming there would get anyway.
    fn retains(&self, seq: u64) -> bool {
        let at = self.segments.partition_point(|s| s.first_seq <= seq);
        at.checked_sub(1).is_some_and(|i| {
            let s = &self.segments[i];
            s.first_record_seq().is_some_and(|first| first <= seq) && seq <= s.last_seq
        })
    }

    /// Read up to `limit` packets starting at `start_seq`, returning `(packets, next_cursor_seq)`.
    pub fn read_from(&self, start_seq: u64, limit: usize) -> ReadResult {
        self.read_from_selected(start_seq, limit, limit, |_, _, _| true, |_| true)
    }

    /// Read up to `limit` packets that `keep` accepts, scanning at most `scan_limit` records
    /// from `start_seq`, with a per-stream test, `wants`, as in [`Self::plan_read`]. Only
    /// accepted records' payloads are copied. The cursor moves past every scanned record,
    /// accepted or not.
    pub fn read_from_selected(
        &self,
        start_seq: u64,
        limit: usize,
        scan_limit: usize,
        wants: impl FnMut(&str, &SourceId, char) -> bool,
        keep: impl FnMut(&RingEntryView<'_>) -> bool,
    ) -> ReadResult {
        let (pkts, cursor, _) = self
            .plan_read(start_seq, scan_limit, wants)
            .read(limit, scan_limit, &mut None, keep)?;
        Ok((pkts, cursor))
    }

    /// Decide, without touching the disk, what a read from `start_seq` has to look at. The plan
    /// borrows nothing from the ring, so the ring lock can be released before [`ReadPlan::read`].
    ///
    /// `wants(station_id, source_id, data_type)` lets a sealed segment be skipped, or entered
    /// further in; it must accept every stream the read may keep. A skipped segment costs its
    /// stream count against `scan_limit`.
    pub fn plan_read(
        &self,
        start_seq: u64,
        scan_limit: usize,
        mut wants: impl FnMut(&str, &SourceId, char) -> bool,
    ) -> ReadPlan {
        let mut plan = ReadPlan {
            dir: self.path.clone(),
            steps: Vec::new(),
            streams: Arc::clone(&self.streams),
            evicted_upto: Arc::clone(&self.evicted_upto),
            cursor: self.next_seq,
            end: u64::MAX,
            head: None,
        };
        let Some(oldest) = self.oldest_seq() else {
            return plan;
        };
        let start = start_seq.max(oldest);
        if start >= self.next_seq {
            return plan;
        }
        plan.cursor = start;
        let mut cursor = start;
        // Upper bound of what the steps planned so far can scan.
        let mut planned = 0;
        let open = self.segments.len() - 1;
        let from = self
            .segments
            .partition_point(|s| s.first_seq <= start)
            .saturating_sub(1);
        let mut complete = true;
        for (i, seg) in self.segments.iter().enumerate().skip(from) {
            if planned >= scan_limit {
                complete = false;
                break;
            }
            if seg.count == 0 || seg.last_seq < cursor {
                continue;
            }
            let mut seek = cursor;
            // Checked on entering a sealed segment, also mid-way; the open one is always read.
            if i != open {
                let wanted = seg.streams.iter().filter(|s| {
                    let meta = self.streams.get(s.id);
                    s.last_seq >= cursor && wants(&meta.station_id, &meta.source_id, s.data_type)
                });
                let Some(first) = wanted.map(|s| s.first_seq).min() else {
                    cursor = seg.last_seq + 1;
                    planned += seg.streams.len();
                    plan.steps.push(Step::Skip {
                        cost: seg.streams.len(),
                        first: seg.first_record_seq().unwrap_or(cursor),
                        next: cursor,
                    });
                    continue;
                };
                seek = seek.max(first);
            }
            planned = planned.saturating_add((seg.last_seq + 1).saturating_sub(seek) as usize);
            cursor = seg.last_seq + 1;
            plan.steps.push(Step::Read {
                first_seq: seg.first_seq,
                open: self.open_file.clone().filter(|_| i == open),
                from: seg.seek(seek),
                bytes: seg.bytes,
                seek,
                next: cursor,
            });
        }
        // The steps reach the head: what they do not return is lost, not still to come.
        plan.head = complete.then_some(self.next_seq);
        plan
    }

    /// Interned stream identity count; ids are per-instance and rebuilt on open.
    #[cfg(test)]
    fn interned_stream_count(&self) -> usize {
        self.streams.len()
    }

    /// Every byte appended and not yet handed to writeback. Start these after releasing the ring
    /// lock: `sync_file_range` can block while the disk queue is full.
    pub fn take_writeback(&mut self) -> Vec<Writeback> {
        let open = self.take_open_writeback().filter(|w| w.len > 0);
        self.sealed_writebacks.drain(..).chain(open).collect()
    }

    /// Record that the flush task has synced these sealed segments, so shutdown skips them.
    pub fn mark_synced(&mut self, first_seqs: &[u64]) {
        for seg in &mut self.segments {
            seg.synced |= first_seqs.contains(&seg.first_seq);
        }
    }

    /// The bytes of the open segment not yet handed out (maybe none), with its descriptor.
    fn take_open_writeback(&mut self) -> Option<Writeback> {
        let file = Arc::clone(self.open_file.as_ref()?);
        let bytes = self.segments.back()?.bytes;
        let offset = std::mem::replace(&mut self.flushed, bytes);
        Some(Writeback {
            file,
            offset,
            len: bytes - offset,
            sealed: None,
        })
    }

    /// Sync every retained segment, record the clean shutdown and close the ring to appends.
    pub fn graceful_shutdown(&mut self) -> Result<(), RingError> {
        self.shut_down(None)
    }

    /// [`Self::graceful_shutdown`] that gives up, leaving no clean marker, when segments remain to
    /// be synced at `deadline`.
    /// shortcut: checked between segments, so one `fdatasync` hung on a dead disk can overrun it.
    pub fn graceful_shutdown_before(&mut self, deadline: Instant) -> Result<(), RingError> {
        self.shut_down(Some(deadline))
    }

    fn shut_down(&mut self, deadline: Option<Instant>) -> Result<(), RingError> {
        self.closed = true;
        if let Err(err) = self.sync_for_shutdown(deadline) {
            if !matches!(err, RingError::SyncDeadline { .. }) {
                // The page cache can no longer be trusted: the next start must not keep this
                // epoch, whatever the boot. Best effort, the disk is failing.
                let meta = Meta {
                    epoch: self.epoch,
                    clean_next_seq: 0,
                    boot_id: String::new(),
                };
                let _ = write_meta(&self.path, &meta, false);
            }
            return Err(err);
        }
        let io_err = |source| RingError::Io {
            path: self.path.clone(),
            source,
        };
        let meta = Meta {
            epoch: self.epoch,
            clean_next_seq: self.next_seq,
            boot_id: current_boot_id(),
        };
        write_meta(&self.path, &meta, true).map_err(io_err)?;
        self.flushed = self.segments.back().map_or(0, |s| s.bytes);
        Ok(())
    }

    fn sync_for_shutdown(&mut self, deadline: Option<Instant>) -> Result<(), RingError> {
        // Only the open segment and the sealed ones the flush task has not synced (yet) can have
        // dirty pages. Newest first: that is where they are.
        let n = self.segments.len();
        for i in (0..n).rev() {
            let seg = &self.segments[i];
            let left = (0..=i)
                .filter(|&j| j + 1 == n || !self.segments[j].synced)
                .count();
            if left > 0 && deadline.is_some_and(|d| Instant::now() >= d) {
                return Err(RingError::SyncDeadline { left });
            }
            let path = segment_path(&self.path, seg.first_seq);
            let seg_err = |source| RingError::Io {
                path: path.clone(),
                source,
            };
            // Also for the open segment: a missing file must not be marked clean.
            let by_path = File::open(&path).map_err(seg_err)?;
            // Not the file the index describes (replaced or cut short): its records are gone.
            let on_disk = by_path.metadata().map_err(seg_err)?;
            if !on_disk.is_file() || on_disk.len() < seg.bytes {
                return Err(seg_err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "segment is not the indexed file",
                )));
            }
            if i + 1 != n && seg.synced {
                continue;
            }
            // Its held descriptor is the one that has seen every writeback error.
            let file = match &self.open_file {
                Some(file) if i + 1 == n => file.as_ref(),
                _ => &by_path,
            };
            file.sync_data().map_err(seg_err)?;
            self.segments[i].synced = true;
        }
        self.sealed_writebacks.clear();
        // The last sync may have returned after the deadline: the stop budget is spent.
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(RingError::SyncDeadline { left: 0 });
        }
        Ok(())
    }
}

/// `(packets, next_cursor_seq)` of a read.
pub type ReadResult = Result<(Vec<RingPacket>, u64), RingError>;

/// What a read will look at, snapshotted under the ring lock by [`RingBuffer::plan_read`].
pub struct ReadPlan {
    dir: PathBuf,
    steps: Vec<Step>,
    streams: Arc<StreamInterner>,
    evicted_upto: Arc<AtomicU64>,
    /// Where the read starts.
    cursor: u64,
    /// Exclusive: see [`Self::until`].
    end: u64,
    /// `next_seq` at planning, when the steps run up to it.
    head: Option<u64>,
}

/// Where a reader stopped, so its next batch goes on from there instead of opening the segment
/// again and walking up from a checkpoint.
pub struct ReadResume {
    first_seq: u64,
    /// Sequence of the first record at or after `offset`, at the latest.
    next_seq: u64,
    offset: u64,
    file: Arc<File>,
}

enum Step {
    /// A sealed segment without a wanted stream.
    Skip { cost: usize, first: u64, next: u64 },
    Read {
        first_seq: u64,
        /// The open segment's descriptor; a sealed one is opened by the read.
        open: Option<Arc<File>>,
        from: u64,
        bytes: u64,
        seek: u64,
        next: u64,
    },
}

impl ReadPlan {
    /// The descriptor `held` or the segment's file; `None` when the segment was evicted since
    /// planning. A segment that is still indexed but missing has lost records: an error.
    fn step_file(&self, first_seq: u64, held: Option<Arc<File>>) -> io::Result<Option<Arc<File>>> {
        if held.is_some() {
            return Ok(held);
        }
        match File::open(segment_path(&self.dir, first_seq)) {
            Ok(file) => Ok(Some(Arc::new(file))),
            Err(err)
                if err.kind() == io::ErrorKind::NotFound
                    && first_seq <= self.evicted_upto.load(Ordering::Acquire) =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Stop before the Sequence `end`: no record at or after it is returned, and no segment that
    /// starts there is opened. The cursor of a read that got that far is at least `end`.
    pub fn until(mut self, end: u64) -> Self {
        self.end = end;
        self
    }

    /// Do the disk reads: up to `limit` packets that `keep` accepts, scanning at most
    /// `scan_limit` records. Returns them with the Sequence to go on from, which can be short of
    /// the head. A segment evicted since planning ends the read before it, so the next plan sees
    /// that the reader was lapped. A reader keeps `resume` between its batches (`None` to start).
    ///
    /// The third value counts Sequences that the store should hold between the start and the
    /// returned cursor but does not (damaged slots, a tail lost in a crash); the cursor moves
    /// over them, since they are not coming back.
    pub fn read(
        mut self,
        limit: usize,
        scan_limit: usize,
        resume: &mut Option<ReadResume>,
        mut keep: impl FnMut(&RingEntryView<'_>) -> bool,
    ) -> Result<(Vec<RingPacket>, u64, u64), RingError> {
        let mut out = Vec::new();
        let mut lost = 0;
        let mut cursor = self.cursor;
        // Sequences are dense in the store: the one the next slot must carry, up to which
        // everything is accounted for.
        let mut expected = self.cursor;
        let mut scanned = 0;
        let mut exhausted = true;
        for step in std::mem::take(&mut self.steps) {
            if out.len() >= limit || scanned >= scan_limit {
                exhausted = false;
                break;
            }
            let (first_seq, open, mut from, bytes, seek, next) = match step {
                Step::Skip { cost, first, next } => {
                    scanned += cost;
                    lost += first.saturating_sub(expected);
                    cursor = next;
                    expected = next;
                    continue;
                }
                Step::Read { first_seq, .. } if first_seq >= self.end => {
                    cursor = cursor.max(self.end);
                    exhausted = false;
                    break;
                }
                Step::Read {
                    first_seq,
                    open,
                    from,
                    bytes,
                    seek,
                    next,
                } => (first_seq, open, from, bytes, seek, next),
            };
            // The plan jumped over records of unwanted streams the summary vouches for: not lost.
            expected = expected.max(seek);
            let read_err = |source| RingError::Io {
                path: segment_path(&self.dir, first_seq),
                source,
            };
            let resumed = resume.as_ref().filter(|r| r.first_seq == first_seq);
            // Only forwards: a position past `seek` would skip records.
            if let Some(r) = resumed
                && r.next_seq <= seek
            {
                from = from.max(r.offset);
            }
            let held = open.or_else(|| resumed.map(|r| Arc::clone(&r.file)));
            let Some(file) = self.step_file(first_seq, held).map_err(read_err)? else {
                exhausted = false;
                break;
            };
            let mut stopped = None;
            let mut full = false;
            walk_slots(&file, from, bytes, first_seq, |offset, slot, record| {
                if slot.seq >= self.end {
                    return false;
                }
                if slot.seq >= seek && (out.len() >= limit || scanned >= scan_limit) {
                    full = true;
                    return false;
                }
                // After the stop above, so a gap before a slot left for the next batch is
                // counted by that batch only.
                if slot.seq >= expected {
                    lost += slot.seq - expected;
                    expected = slot.seq + 1;
                }
                if slot.seq < seek {
                    return true;
                }
                scanned += 1;
                cursor = slot.seq + 1;
                stopped = Some((cursor, offset + aligned_len_of(record.len()) as u64));
                let Some(hdr) = parse_stored(record) else {
                    return true;
                };
                let Some(id) = self.streams.lookup(&hdr.source_id) else {
                    return true;
                };
                let meta = self.streams.get(id);
                let view = RingEntryView {
                    seq: slot.seq,
                    start_time: slot.start_time,
                    end_time: slot.end_time,
                    station_id: &meta.station_id,
                    source_id: &meta.source_id,
                    data_type: slot.data_type,
                };
                if keep(&view) {
                    out.push(RingPacket {
                        seq: slot.seq,
                        mseed_version: slot.mseed_version,
                        data_type: slot.data_type,
                        source_id: (*meta.source_id).clone(),
                        station_id: meta.station_id.clone(),
                        start_time: slot.start_time,
                        end_time: slot.end_time,
                        raw: record.to_vec(),
                    });
                }
                true
            })
            .map_err(read_err)?;
            if let Some((next_seq, offset)) = stopped {
                *resume = Some(ReadResume {
                    first_seq,
                    next_seq,
                    offset,
                    file,
                });
            }
            if full {
                exhausted = false;
                break;
            }
            // The segment ends short of what its index says it holds.
            let end = next.min(self.end);
            lost += end.saturating_sub(expected);
            expected = expected.max(end);
            cursor = next;
        }
        // Nothing planned lies between the last step and the head.
        if let (true, Some(head)) = (exhausted, self.head) {
            let end = head.min(self.end);
            lost += end.saturating_sub(expected);
            cursor = cursor.max(end);
        }
        Ok((out, cursor, lost))
    }
}

/// Only a new stream copies the table away from the read plans holding it.
fn intern(streams: &mut Arc<StreamInterner>, sid: &SourceId) -> StreamId {
    match streams.lookup(sid) {
        Some(id) => id,
        None => Arc::make_mut(streams).intern(sid),
    }
}

/// What the retained segments hold of a stream: (begin_seq, begin_time, end_time).
type Remaining = (u64, NsTime, NsTime);

/// [`Remaining`] of the streams of an evicted segment, found by walking every retained one. A
/// table indexed by [`StreamId`] with no hashing, since this runs under the write lock for up to
/// a million entries. A stream with a second data type (rare) goes to `more`.
struct Left {
    /// The data type each stream is tracked for; `'\0'`: not in the evicted segment.
    data_type: Vec<char>,
    /// `begin_seq == u64::MAX`: nothing retained yet.
    acc: Vec<Remaining>,
    more: HashMap<(StreamId, char), Remaining>,
    /// Streams of the evicted segment not seen in a retained one yet.
    unresolved: usize,
}

const NOTHING: Remaining = (u64::MAX, NsTime(i64::MAX), NsTime(i64::MIN));

impl Left {
    fn new(ids: usize, evicted: &[SegStream]) -> Self {
        let mut left = Self {
            data_type: vec!['\0'; ids],
            acc: vec![NOTHING; ids],
            more: HashMap::new(),
            unresolved: evicted.len(),
        };
        for s in evicted {
            let slot = &mut left.data_type[s.id.0 as usize];
            if *slot == '\0' {
                *slot = s.data_type;
            } else if *slot != s.data_type {
                left.more.insert((s.id, s.data_type), NOTHING);
            }
        }
        left
    }

    fn merge(&mut self, s: &SegStream) {
        let id = s.id.0 as usize;
        let acc = if self.data_type[id] == s.data_type {
            &mut self.acc[id]
        } else if let Some(acc) = self.more.get_mut(&(s.id, s.data_type)) {
            acc
        } else {
            return;
        };
        self.unresolved -= usize::from(acc.0 == u64::MAX);
        acc.0 = acc.0.min(s.first_seq);
        acc.1 = acc.1.min(s.min_start);
        acc.2 = acc.2.max(s.max_end);
    }

    /// `None`: no retained segment holds the stream any more.
    fn get(&self, id: StreamId, data_type: char) -> Option<Remaining> {
        let acc = if self.data_type[id.0 as usize] == data_type {
            self.acc[id.0 as usize]
        } else {
            self.more[&(id, data_type)]
        };
        (acc.0 != u64::MAX).then_some(acc)
    }
}

/// An unknown (empty) boot id on either side proves nothing.
fn same_boot(stored: &str, current: &str) -> bool {
    !current.is_empty() && stored == current
}

/// Header of a record that was fully validated when it was appended.
fn parse_stored(record: &[u8]) -> Option<crust_mseed::RecordHeader<'_>> {
    let options = ParseOptions {
        validate_crc: false,
        validate_extra_json: false,
    };
    parse_header_with_options(record, options).ok()
}

/// The index entry of a single record.
fn seg_stream(id: StreamId, slot: &SlotHeader) -> SegStream {
    SegStream {
        id,
        data_type: slot.data_type,
        mseed_version: slot.mseed_version,
        count: 1,
        first_seq: slot.seq,
        last_seq: slot.seq,
        min_start: slot.start_time,
        max_end: slot.end_time,
    }
}

fn stream_key(meta: &StreamMeta, data_type: char) -> (String, String, char) {
    (
        meta.source_id.location().to_string(),
        meta.source_id.channel_code(),
        data_type,
    )
}

/// Merge records newer than those already counted into the station stats. `true` when `s` starts
/// before the stream's newest record ends.
fn add_station_stats(
    stations: &mut BTreeMap<String, StationRingStats>,
    meta: &StreamMeta,
    s: &SegStream,
) -> bool {
    let st = stations
        .entry(meta.station_id.clone())
        .or_insert_with(|| StationRingStats {
            station_id: meta.station_id.clone(),
            network: meta.source_id.network().to_string(),
            station: meta.source_id.station().to_string(),
            begin_seq: s.first_seq,
            end_seq: s.last_seq,
            streams: BTreeMap::new(),
        });
    st.begin_seq = st.begin_seq.min(s.first_seq);
    st.end_seq = st.end_seq.max(s.last_seq);

    let key = stream_key(meta, s.data_type);
    let stream = st
        .streams
        .entry(key)
        .or_insert_with_key(|(location, channel, data_type)| StreamRingStats {
            location: location.clone(),
            channel: channel.clone(),
            data_type: *data_type,
            mseed_version: s.mseed_version,
            begin_time: s.min_start,
            end_time: s.max_end,
            begin_seq: s.first_seq,
            end_seq: s.last_seq,
            packet_count: 0,
        });
    let out_of_order = stream.packet_count > 0 && s.min_start < stream.end_time;
    stream.mseed_version = s.mseed_version;
    stream.begin_time = stream.begin_time.min(s.min_start);
    stream.end_time = stream.end_time.max(s.max_end);
    stream.begin_seq = stream.begin_seq.min(s.first_seq);
    stream.end_seq = stream.end_seq.max(s.last_seq);
    stream.packet_count = stream.packet_count.saturating_add(s.count);
    out_of_order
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

    #[test]
    fn automatic_segment_size_bounds_the_segment_count() {
        let sizes = [
            (32 * 1024, 8 * 1024),
            (256 * MIB, 64 * MIB),
            (4096 * MIB, 64 * MIB),
            (8192 * MIB, 128 * MIB),
            (16384 * MIB, 256 * MIB),
            (65536 * MIB, 256 * MIB),
        ];
        for (budget, segment) in sizes {
            assert_eq!(auto_segment_bytes(budget), segment, "budget {budget}");
        }
    }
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
    fn appends_after_a_clean_shutdown_are_recovered_by_scan() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("stale_clean");
        let rec = epoch_test_record();
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.append(&rec).unwrap();
            rb.graceful_shutdown().unwrap();
        }
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            assert!(!rb.recovered_from_scan());
            assert_eq!(rb.append(&rec).unwrap().seq, 3);
        }
        let reopened = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(reopened.recovered_from_scan());
        assert_eq!(reopened.len(), 3);
        assert_eq!(reopened.newest_seq(), Some(3));
    }

    #[test]
    fn v3_resume_crosses_a_segment_boundary() {
        let dir = TempDir::new().unwrap();
        let mut rb =
            RingBuffer::open_with_segment_bytes(dir.path().join("v3"), 8 * 1104, 1104).unwrap();
        rb.set_next_seq(0x00FF_FFFE);
        let rec = epoch_test_record();
        for _ in 0..6 {
            rb.append(&rec).unwrap();
        }
        // Two records per segment: the wrap lands on the first boundary.
        assert_eq!(rb.segments.len(), 3);
        for (wire, seq) in [
            (0x00FF_FFFF, 0x00FF_FFFF),
            (0, 0x0100_0000),
            (3, 0x0100_0003),
            (0x0012_3456, 0x00FF_FFFE),
        ] {
            assert_eq!(rb.resolve_v3_start_seq(wire), seq, "wire {wire:06X}");
        }
        let (pkts, _) = rb
            .read_from(rb.resolve_v3_start_seq(0x00FF_FFFF), usize::MAX)
            .unwrap();
        assert_eq!(
            pkts.iter().map(|p| p.seq).collect::<Vec<_>>(),
            (0x00FF_FFFF..=0x0100_0003).collect::<Vec<u64>>()
        );
    }

    #[test]
    fn v3_resume_tries_the_previous_wrap_when_the_newest_candidate_is_not_retained() {
        let dir = TempDir::new().unwrap();
        let mut rb =
            RingBuffer::open_with_segment_bytes(dir.path().join("v3gap"), 8 * 1104, 1104).unwrap();
        let rec = epoch_test_record();
        // Two segments, [5, 6] and [0x100000A, 0x100000B], with a hole between them.
        for seq in [5, 0x0100_000A] {
            rb.set_next_seq(seq);
            rb.append(&rec).unwrap();
            rb.append(&rec).unwrap();
        }
        assert_eq!(rb.resolve_v3_start_seq(0x00_000B), 0x0100_000B);
        // 0x1000005 is not retained; the record with that wire value one wrap earlier is.
        assert_eq!(rb.resolve_v3_start_seq(0x00_0006), 6);
        // Neither wrap holds it.
        assert_eq!(rb.resolve_v3_start_seq(0x00_0008), 5);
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
            // Dropped without graceful_shutdown: `meta` keeps its running marker.
            rb.append(&rec).unwrap();
        }
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.epoch(), epoch);
        assert_eq!(rb.len(), 2);
    }

    #[test]
    fn unclean_stop_across_a_reboot_changes_the_epoch() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_reboot");
        let rec = epoch_test_record();
        let epoch = {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.append(&rec).unwrap();
            rb.epoch()
        };
        // A host crash: page cache lost (the last record never reached disk) and a new boot.
        let seg = segment_path(&path, 1);
        let one_slot = aligned_len_of(rec.len()) as u64;
        File::options()
            .write(true)
            .open(&seg)
            .unwrap()
            .set_len(one_slot)
            .unwrap();
        let mut meta = read_meta(&path).unwrap();
        meta.boot_id = "an-earlier-boot".into();
        write_meta(&path, &meta, false).unwrap();

        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.next_seq(), 2, "Sequence 2 was already handed out");
        assert_ne!(
            rb.epoch(),
            epoch,
            "reused Sequences must come with a new epoch"
        );
    }

    #[test]
    fn unclean_stop_with_an_unknown_boot_id_changes_the_epoch() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_no_boot_id");
        let epoch = {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&epoch_test_record()).unwrap();
            rb.epoch()
        };
        let mut meta = read_meta(&path).unwrap();
        meta.boot_id = String::new();
        write_meta(&path, &meta, false).unwrap();

        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_ne!(rb.epoch(), epoch, "cannot prove it was the same boot");
    }

    #[test]
    fn only_two_known_equal_boot_ids_are_the_same_boot() {
        assert!(same_boot("a", "a"));
        for (stored, current) in [("a", "b"), ("", "a"), ("a", ""), ("", "")] {
            assert!(!same_boot(stored, current), "{stored:?} {current:?}");
        }
    }

    #[test]
    fn unclean_stop_right_after_a_clean_reopen_is_detected() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_marker");
        let rec = epoch_test_record();
        {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&rec).unwrap();
            rb.graceful_shutdown().unwrap();
        }
        // Reopened and stopped uncleanly without appending: next_seq equals the clean value.
        drop(RingBuffer::open_or_create(&path, 32 * 1024).unwrap());
        assert!(
            RingBuffer::open_or_create(&path, 32 * 1024)
                .unwrap()
                .recovered_from_scan()
        );
    }

    #[test]
    fn every_sealed_writeback_is_left_for_the_flush_task() {
        let dir = TempDir::new().unwrap();
        let rec = epoch_test_record();
        let slot = aligned_len_of(rec.len()) as u64;
        let seg = 16 * 1024;
        let per_seg = seg as u64 / slot;
        let mut rb =
            RingBuffer::open_with_segment_bytes(dir.path().join("wb"), 3 * seg, seg).unwrap();
        let ranges = |rb: &mut RingBuffer| -> Vec<(u64, u64)> {
            rb.take_writeback()
                .iter()
                .map(|w| (w.offset, w.len))
                .collect()
        };
        // Two rotations between flush ticks; the rotations must not start writeback themselves
        // (they hold the ring lock).
        for _ in 0..=2 * per_seg {
            rb.append(&rec).unwrap();
        }
        let sealed = (0, per_seg * slot);
        assert_eq!(ranges(&mut rb), [sealed, sealed, (0, slot)]);
        assert!(ranges(&mut rb).is_empty());

        // Ranges of segments evicted before the next tick are dropped with their file handles.
        for _ in 0..8 * per_seg {
            rb.append(&rec).unwrap();
        }
        assert_eq!(rb.take_writeback().len(), rb.segments.len());
    }

    #[test]
    fn epoch_changes_when_ring_is_recreated() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_recreate.bin");
        let first = RingBuffer::open_or_create(&path, 32 * 1024)
            .unwrap()
            .epoch();
        std::fs::remove_dir_all(&path).unwrap();
        let second = RingBuffer::open_or_create(&path, 32 * 1024)
            .unwrap()
            .epoch();
        assert_ne!(first, second);
    }

    #[test]
    fn damaged_metadata_gets_a_new_persisted_epoch() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("epoch_damaged");
        let epoch = {
            let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            rb.append(&epoch_test_record()).unwrap();
            rb.graceful_shutdown().unwrap();
            rb.epoch()
        };
        fs::write(path.join("meta"), b"garbage").unwrap();
        let renewed = {
            let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
            assert_eq!(rb.len(), 1);
            assert_ne!(rb.epoch(), epoch);
            rb.epoch()
        };
        // Persisted immediately: a crash right after the first open must not change it again.
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert_eq!(rb.epoch(), renewed);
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
        let (pkts, next) = reopened.read_from(1, 10).unwrap();
        assert_eq!(pkts.len(), 1);
        assert_eq!(pkts[0].seq, 1);
        assert_eq!(pkts[0].raw, rec);
        assert_eq!(next, 2);
    }

    #[test]
    fn large_packets_evicting_all_prior_segments_survive_clean_restart() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("evict_all");

        let sid = SourceId::from_nslc("XX", "EVICT", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 2, 1, 0, 0, 0, 0).unwrap();
        let mut big_opts = PackOptions::new(sid, t, 100.0);
        big_opts.encoding = Encoding::Steim2;
        big_opts.record_len = 2048;
        let big_rec = pack_v2(&big_opts, SampleSlice::I32(&[42, 43, 44]))
            .unwrap()
            .0
            .pop()
            .unwrap();

        {
            // A segment holds one 2088 B slot; the budget holds two segments.
            let mut rb = RingBuffer::open_with_segment_bytes(&path, 4176, 2088).unwrap();
            for _ in 0..4 {
                rb.append(&epoch_test_record()).unwrap();
            }
            assert_eq!(rb.len(), 4);
            rb.append(&big_rec).unwrap();
            assert_eq!(rb.append(&big_rec).unwrap().seq, 6);
            assert_eq!(rb.append(&big_rec).unwrap().seq, 7);
            assert_eq!(rb.len(), 2);
            rb.graceful_shutdown().unwrap();
        }

        let reopened = RingBuffer::open_with_segment_bytes(&path, 4176, 2088).unwrap();
        assert!(!reopened.recovered_from_scan());
        assert_eq!(reopened.len(), 2);
        assert_eq!(reopened.oldest_seq(), Some(6));
        assert_eq!(reopened.newest_seq(), Some(7));
        let (pkts, next) = reopened.read_from(1, 10).unwrap();
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![6, 7]);
        assert_eq!(pkts[0].raw, big_rec);
        assert_eq!(next, 8);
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
        let (pkts, _) = rb.read_from(oldest, usize::MAX).unwrap();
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
            // Drop without graceful_shutdown: `meta` keeps its running marker.
        }
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.interned_stream_count(), 3);
        let oldest = rb.oldest_seq().unwrap();
        let (pkts, _) = rb.read_from(oldest, usize::MAX).unwrap();
        for p in &pkts {
            let orig = originals
                .iter()
                .find(|(seq, _, _)| *seq == p.seq)
                .expect("seq roundtrip");
            assert_eq!(p.station_id, orig.1);
            assert_eq!(p.raw, orig.2);
        }

        // Clean reopen path: graceful shutdown then reopen.
        drop(rb);
        let mut rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        rb.graceful_shutdown().unwrap();
        drop(rb);
        let rb = RingBuffer::open_or_create(&path, 32 * 1024).unwrap();
        assert!(!rb.recovered_from_scan());
        assert_eq!(rb.interned_stream_count(), 3);
        let (pkts2, _) = rb.read_from(oldest, usize::MAX).unwrap();
        assert_eq!(
            pkts2.iter().map(|p| p.seq).collect::<Vec<_>>(),
            pkts.iter().map(|p| p.seq).collect::<Vec<_>>()
        );
    }

    #[test]
    fn mixed_record_sizes_roundtrip_across_segments() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("derive.bin");
        // Mixed record sizes leave different gaps at segment ends over several rotations.
        let mut appended = Vec::new();
        {
            let mut rb = RingBuffer::open_or_create(&path, 16 * 1024).unwrap();
            for k in 0..120u8 {
                let reclen = if k % 5 == 0 { 2048 } else { 512 };
                let sid = SourceId::from_nslc("XX", "DER", "00", "BHZ").unwrap();
                let t = NsTime::from_ymd_hms_ns(2024, 8, 1, 0, k % 60, k % 60, 0).unwrap();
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
            // Live: every retained record's payload equals the appended bytes.
            let oldest = rb.oldest_seq().unwrap();
            let (pkts, _) = rb.read_from(oldest, usize::MAX).unwrap();
            for p in &pkts {
                let (_, rec) = appended.iter().find(|(s, _)| *s == p.seq).unwrap();
                assert_eq!(&p.raw, rec, "live seq {}", p.seq);
            }
            // Drop ungracefully so the next open scans the open segment.
        }
        let rb = RingBuffer::open_or_create(&path, 16 * 1024).unwrap();
        assert!(rb.recovered_from_scan());
        let oldest = rb.oldest_seq().unwrap();
        let (pkts, _) = rb.read_from(oldest, usize::MAX).unwrap();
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
        let (pkts, cursor) = rb
            .read_from_selected(1, 64, 64, |_, _, _| true, |e| e.station_id == "XX_A")
            .unwrap();
        assert_eq!(pkts.iter().map(|p| p.seq).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(cursor, 6);
        let (empty, head_cursor) = rb
            .read_from_selected(6, 64, 64, |_, _, _| true, |e| e.station_id == "XX_A")
            .unwrap();
        assert!(empty.is_empty());
        assert_eq!(head_cursor, 6);
    }

    #[test]
    fn filtered_read_copies_accepted_payloads_only() {
        let (_dir, mut rb) = filtered_test_ring();
        let a = filtered_test_record("A");
        let b = filtered_test_record("B");
        for rec in [&a, &b, &a] {
            rb.append(rec).unwrap();
        }
        let (pkts, cursor) = rb
            .read_from_selected(1, 64, 64, |_, _, _| true, |e| e.station_id == "XX_A")
            .unwrap();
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
        let (pkts, cursor) = rb
            .read_from_selected(
                1,
                64,
                4,
                |_, _, _| true,
                |e| {
                    calls += 1;
                    e.station_id == "XX_A"
                },
            )
            .unwrap();
        assert!(pkts.is_empty());
        assert_eq!(calls, 4);
        assert_eq!(cursor, 5);
        // Third call starting at 9 reaches A (seq 11).
        let (pkts, cursor) = rb
            .read_from_selected(9, 64, 4, |_, _, _| true, |e| e.station_id == "XX_A")
            .unwrap();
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
        let (pkts, cursor) = rb
            .read_from_selected(
                1,
                2,
                64,
                |_, _, _| true,
                |_| {
                    calls += 1;
                    true
                },
            )
            .unwrap();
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
        let (pkts, _) = rb
            .read_from_selected(0, 4, 4, |_, _, _| true, |_| true)
            .unwrap();
        assert_eq!(pkts.first().map(|p| p.seq), Some(oldest));
        // A start at or past the head reads nothing and returns the head.
        for start in [head, head + 10] {
            let (pkts, cursor) = rb
                .read_from_selected(start, 4, 4, |_, _, _| true, |_| true)
                .unwrap();
            assert!(pkts.is_empty());
            assert_eq!(cursor, head);
        }
        // Keep-all with scan_limit == limit is exactly read_from, including limit 0.
        for (start, limit) in [(oldest, 3), (oldest + 5, 7), (oldest, 0)] {
            let filtered = rb
                .read_from_selected(start, limit, limit, |_, _, _| true, |_| true)
                .unwrap();
            let plain = rb.read_from(start, limit).unwrap();
            assert_eq!(
                filtered.0.iter().map(|p| p.seq).collect::<Vec<_>>(),
                plain.0.iter().map(|p| p.seq).collect::<Vec<_>>()
            );
            assert_eq!(filtered.1, plain.1);
        }
    }
}
