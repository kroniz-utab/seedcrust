//! On-disk format of the ring directory: 40 B slots in `<first_seq:016x>.seg` files, a summary
//! sidecar (`.idx`) per sealed segment, and the store metadata.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crust_mseed::{NsTime, SourceId, crc32c};
use crust_slink_proto::SL_ALL_DATA_SEQUENCE;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::StreamId;

pub(super) const SLOT_HEADER_SIZE: usize = 40;
const SLOT_MAGIC_PKCR: [u8; 4] = *b"PKCR";
const MAX_RECORD_LEN: usize = crust_mseed::header::MS3_MAX_RECLEN;
/// Read-ahead of a segment walk.
const CHUNK: usize = 64 * 1024;
const FRAME_MAGIC: [u8; 8] = *b"SCRING02";
/// A sealed segment keeps every n-th record offset; the open one keeps them all, so live readers
/// seek straight to the head.
const CHECKPOINT_EVERY: usize = 512;

pub(super) fn aligned_len_of(record_len: usize) -> usize {
    (SLOT_HEADER_SIZE + record_len + 7) & !7
}

pub(super) fn segment_path(dir: &Path, first_seq: u64) -> PathBuf {
    dir.join(format!("{first_seq:016x}.seg"))
}

pub(super) fn sidecar_path(dir: &Path, first_seq: u64) -> PathBuf {
    dir.join(format!("{first_seq:016x}.idx"))
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SlotHeader {
    pub seq: u64,
    pub start_time: NsTime,
    pub end_time: NsTime,
    pub mseed_version: u8,
    pub data_type: char,
}

fn slot_crc(header: &[u8], payload: &[u8]) -> u32 {
    // seq, start, end (8..32), then record_len (4..8), then the payload.
    let crc = crc32c(&header[8..32], 0);
    let crc = crc32c(&header[4..8], crc);
    crc32c(payload, crc)
}

/// Encode one slot (header, record, zero padding to 8 B) into `buf`.
pub(super) fn encode_slot(buf: &mut Vec<u8>, slot: &SlotHeader, record: &[u8]) {
    buf.clear();
    buf.extend_from_slice(&SLOT_MAGIC_PKCR);
    buf.extend_from_slice(&(record.len() as u32).to_le_bytes());
    buf.extend_from_slice(&slot.seq.to_le_bytes());
    buf.extend_from_slice(&slot.start_time.as_nanos().to_le_bytes());
    buf.extend_from_slice(&slot.end_time.as_nanos().to_le_bytes());
    let crc = slot_crc(buf, record);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&[slot.mseed_version, slot.data_type as u8, 0, 0]);
    buf.extend_from_slice(record);
    buf.resize(aligned_len_of(record.len()), 0);
}

fn le_u64(b: &[u8]) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[..8]);
    u64::from_le_bytes(a)
}

fn le_u32(b: &[u8]) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[..4]);
    u32::from_le_bytes(a)
}

/// Make `buf` hold `want` bytes at file offset `pos`; `UnexpectedEof` when the file, shorter than
/// the indexed `end`, ends before that.
fn fill(
    file: &File,
    buf: &mut Vec<u8>,
    base: &mut u64,
    pos: u64,
    want: usize,
    end: u64,
) -> io::Result<()> {
    if pos >= *base && pos + want as u64 <= *base + buf.len() as u64 {
        return Ok(());
    }
    let len = (want.max(CHUNK) as u64).min(end - pos) as usize;
    buf.resize(len, 0);
    let mut got = 0;
    while got < len {
        match file.read_at(&mut buf[got..], pos + got as u64) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    buf.truncate(got);
    *base = pos;
    if got < want {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("segment ends before its indexed {end} bytes"),
        ));
    }
    Ok(())
}

/// Call `visit(offset, header, record)` for each intact slot in `from..end` whose Sequence is at
/// least `min_seq` and above the one before, until it returns `false`. Torn or lost writes fail
/// the checks and are stepped over 8 bytes at a time.
pub(super) fn walk_slots(
    file: &File,
    from: u64,
    end: u64,
    mut min_seq: u64,
    mut visit: impl FnMut(u64, &SlotHeader, &[u8]) -> bool,
) -> io::Result<()> {
    let (mut buf, mut base, mut pos) = (Vec::new(), from, from);
    while pos + SLOT_HEADER_SIZE as u64 <= end {
        fill(file, &mut buf, &mut base, pos, SLOT_HEADER_SIZE, end)?;
        let h = &buf[(pos - base) as usize..][..SLOT_HEADER_SIZE];
        let record_len = le_u32(&h[4..]) as usize;
        let seq = le_u64(&h[8..]);
        let aligned = aligned_len_of(record_len.min(MAX_RECORD_LEN)) as u64;
        if h[..4] != SLOT_MAGIC_PKCR
            || !(40..=MAX_RECORD_LEN).contains(&record_len)
            || seq < min_seq.max(1)
            || seq >= SL_ALL_DATA_SEQUENCE
            || pos + aligned > end
        {
            pos += 8;
            continue;
        }
        fill(file, &mut buf, &mut base, pos, aligned as usize, end)?;
        let slot = &buf[(pos - base) as usize..][..aligned as usize];
        let (header, rest) = slot.split_at(SLOT_HEADER_SIZE);
        let record = &rest[..record_len];
        if slot_crc(header, record) != le_u32(&header[32..]) {
            pos += 8;
            continue;
        }
        let parsed = SlotHeader {
            seq,
            start_time: NsTime(le_u64(&header[16..]) as i64),
            end_time: NsTime(le_u64(&header[24..]) as i64),
            mseed_version: header[36],
            data_type: header[37] as char,
        };
        if !visit(pos, &parsed, record) {
            break;
        }
        min_seq = seq + 1;
        pos += aligned;
    }
    Ok(())
}

/// One stream's records within one segment.
#[derive(Debug, Clone, Copy)]
pub(super) struct SegStream {
    pub id: StreamId,
    pub data_type: char,
    pub mseed_version: u8,
    pub count: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub min_start: NsTime,
    pub max_end: NsTime,
}

/// Position of a stream in the open segment's `streams`.
pub(super) type StreamSlots = HashMap<(StreamId, char), usize>;

/// Everything kept in RAM about one segment file.
#[derive(Debug)]
pub(super) struct Segment {
    /// Names the files; also the next Sequence of an empty open segment.
    pub first_seq: u64,
    pub bytes: u64,
    pub count: u64,
    pub last_seq: u64,
    pub streams: Vec<SegStream>,
    /// Known to be on disk, as of an `fdatasync` after its last write.
    pub synced: bool,
    /// `(seq - first_seq, offset)`.
    checkpoints: Vec<(u32, u32)>,
}

impl Segment {
    pub fn new(first_seq: u64) -> Self {
        Self {
            first_seq,
            bytes: 0,
            count: 0,
            last_seq: 0,
            streams: Vec::new(),
            synced: false,
            checkpoints: Vec::new(),
        }
    }

    /// Index the record written at `offset` while this segment is open.
    pub fn add(&mut self, slots: &mut StreamSlots, offset: u64, record_len: usize, s: SegStream) {
        self.checkpoints
            .push(((s.first_seq - self.first_seq) as u32, offset as u32));
        self.bytes = offset + aligned_len_of(record_len) as u64;
        self.count += 1;
        self.last_seq = s.last_seq;
        let at = *slots.entry((s.id, s.data_type)).or_insert_with(|| {
            self.streams.push(SegStream { count: 0, ..s });
            self.streams.len() - 1
        });
        let acc = &mut self.streams[at];
        acc.count += 1;
        acc.last_seq = s.last_seq;
        acc.mseed_version = s.mseed_version;
        acc.min_start = acc.min_start.min(s.min_start);
        acc.max_end = acc.max_end.max(s.max_end);
    }

    pub fn first_record_seq(&self) -> Option<u64> {
        let &(rel, _) = self.checkpoints.first()?;
        Some(self.first_seq + u64::from(rel))
    }

    /// Offset of the last checkpoint at or before `seq`.
    pub fn seek(&self, seq: u64) -> u64 {
        let rel = seq.saturating_sub(self.first_seq);
        let at = self
            .checkpoints
            .partition_point(|&(r, _)| u64::from(r) <= rel);
        at.checked_sub(1)
            .map_or(0, |i| u64::from(self.checkpoints[i].1))
    }

    /// Thin the checkpoints of a segment that takes no more appends.
    pub fn seal(&mut self) {
        let mut i = 0;
        self.checkpoints.retain(|_| {
            i += 1;
            (i - 1) % CHECKPOINT_EVERY == 0
        });
        self.checkpoints.shrink_to_fit();
        self.streams.shrink_to_fit();
    }

    pub fn write_sidecar(&self, dir: &Path, sid_of: impl Fn(StreamId) -> String) -> io::Result<()> {
        let body = Sidecar {
            bytes: self.bytes,
            checkpoints: self.checkpoints.clone(),
            streams: self
                .streams
                .iter()
                .map(|s| {
                    SidecarStream(
                        sid_of(s.id),
                        s.data_type,
                        s.mseed_version,
                        s.count,
                        s.first_seq,
                        s.last_seq,
                        s.min_start.0,
                        s.max_end.0,
                    )
                })
                .collect(),
        };
        fs::write(sidecar_path(dir, self.first_seq), frame(&body)?)
    }

    /// The sealed segment described by its sidecar, or `None` (rescan) when the sidecar is
    /// missing, damaged or does not match the segment file's length.
    pub fn from_sidecar(
        dir: &Path,
        first_seq: u64,
        file_len: u64,
        mut intern: impl FnMut(&SourceId) -> StreamId,
    ) -> Option<Self> {
        let car: Sidecar = read_framed(&sidecar_path(dir, first_seq))?;
        if car.bytes != file_len {
            return None;
        }
        let mut seg = Self::new(first_seq);
        seg.bytes = car.bytes;
        seg.checkpoints = car.checkpoints;
        for SidecarStream(sid, data_type, mseed_version, count, first, last, min, max) in
            car.streams
        {
            seg.count += count;
            seg.last_seq = seg.last_seq.max(last);
            seg.streams.push(SegStream {
                id: intern(&SourceId::parse(&sid).ok()?),
                data_type,
                mseed_version,
                count,
                first_seq: first,
                last_seq: last,
                min_start: NsTime(min),
                max_end: NsTime(max),
            });
        }
        Some(seg)
    }
}

#[derive(Serialize, Deserialize)]
struct Sidecar {
    bytes: u64,
    checkpoints: Vec<(u32, u32)>,
    streams: Vec<SidecarStream>,
}

/// `(sid, data_type, version, count, first_seq, last_seq, min_start_ns, max_end_ns)`.
#[derive(Serialize, Deserialize)]
struct SidecarStream(String, char, u8, u64, u64, u64, i64, i64);

/// Ring identity and the `next_seq` of the last clean shutdown (`0`: running or never stopped cleanly).
#[derive(Serialize, Deserialize)]
pub(super) struct Meta {
    pub epoch: u64,
    pub clean_next_seq: u64,
    /// Host boot that last opened the ring: after an unclean stop in another boot the page cache,
    /// and with it Sequences already handed out, may be lost.
    #[serde(default)]
    pub boot_id: String,
}

/// The kernel's id of the current boot; empty where unknown.
pub(super) fn current_boot_id() -> String {
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_owned())
        .unwrap_or_default()
}

/// `magic, body length, crc32c(body), JSON body`.
fn frame<T: Serialize>(body: &T) -> io::Result<Vec<u8>> {
    let body = serde_json::to_vec(body)?;
    let mut out = Vec::with_capacity(16 + body.len());
    out.extend_from_slice(&FRAME_MAGIC);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32c(&body, 0).to_le_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

fn read_framed<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let raw = fs::read(path).ok()?;
    if raw.len() < 16 || raw[..8] != FRAME_MAGIC {
        return None;
    }
    let body = &raw[16..];
    if le_u32(&raw[8..]) as usize != body.len() || le_u32(&raw[12..]) != crc32c(body, 0) {
        return None;
    }
    serde_json::from_slice(body).ok()
}

const META_FILE: &str = "meta";

pub(super) fn read_meta(dir: &Path) -> Option<Meta> {
    read_framed(&dir.join(META_FILE))
}

/// Replace the metadata atomically; `durable` also syncs the file and the directory.
pub(super) fn write_meta(dir: &Path, meta: &Meta, durable: bool) -> io::Result<()> {
    let tmp = dir.join("meta.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&frame(meta)?)?;
    if durable {
        file.sync_all()?;
    }
    fs::rename(&tmp, dir.join(META_FILE))?;
    if durable {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}
