# Archive indexing and hot-tail access for crust-fdsnws

Primary-source investigation for Wayfinder ticket #33 anchored to `2026-11-26`, `seedcrust@1fbdecf`, and `crustcomp@398d39c`.

## EarthScope mseedindex and portable-fdsnws-dataselect design

EarthScope's `mseedindex` (`https://github.com/EarthScope/mseedindex`, `src/mseedindex.c` lines 15-80, 125, 1180-1255) models miniSEED archive indexing at section granularity rather than per-record granularity. A section is a contiguous sequence of records sharing the same `(network, station, location, channel, quality)` inside one file.

In `src/mseedindex.c` lines 1184-1240, the SQLite schema defines one main table `tsindex` with 20 columns (`network`, `station`, `location`, `channel`, `quality`, `version`, `starttime`, `endtime`, `samplerate`, `filename`, `byteoffset`, `bytes`, `hash`, `timeindex`, `timespans`, `timerates`, `format`, `filemodtime`, `updated`, `scanned`) and three indexes (`tsindex_nslcse_idx` on `(network, station, location, channel, starttime, endtime)`, `tsindex_filename_idx` on `(filename)`, and `tsindex_updated_idx` on `(updated)`), paired with `PRAGMA case_sensitive_like = ON` so prefix `LIKE` predicates use the `filename` index.

Two mechanisms in `mseedindex` make byte-range serving fast without storing a row per 512-byte record:

1. Sparse sub-index (`subindex = 3600` seconds by default in `src/mseedindex.c` line 125): as a section is scanned, periodic `(epoch_time, byte_offset)` pairs are recorded whenever record timestamps advance past the interval boundary. If out-of-order records place a non-earliest timestamp first in the section (`src/mseedindex.c` lines 20-26), `timeindex` is stored as `NULL` so readers fall back to scanning the full section `[byteoffset, byteoffset + bytes)`.
2. Precomputed span arrays (`timespans` and `timerates`): contiguous coverage segments and sample rates within each section are computed via `mstl3_addmsr` during indexing (`src/mseedindex.c` lines 328-333, 930-945), allowing availability queries to skip raw file I/O.

In `EarthScope/portable-fdsnws-dataselect` (`src/portable_fdsnws_dataselect/miniseed.py` lines 48-60), the FDSN specification permits returning whole covering miniSEED records without trimming samples to exact `[start, end]` boundaries. Using section `(byteoffset, bytes)` plus `timeindex` offsets lets a server seek directly to the bounding sub-window inside large daily archive files via `pread`.

## Recommended SQLite WAL schema for crust-fdsnws

For `var/data/crust-fdsnws/availability.db`, normalizing `mseedindex`'s single text-encoded table into integer nanosecond (`NsTime` `i64`) columns and separate file, section, and span tables simplifies SQL filtering for `fdsnws-availability` (`/query`, `/extent`, `merge`, `mergegaps`, `orderby`, `show=latestupdate`), `fdsnws-station` (`includeavailability`, `matchtimeseries`), and `fdsnws-dataselect` range seeks.

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
PRAGMA case_sensitive_like = ON;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -64000;

CREATE TABLE IF NOT EXISTS archive_files (
    file_id    INTEGER PRIMARY KEY,
    root_id    INTEGER NOT NULL,
    rel_path   TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    mtime_ns   INTEGER NOT NULL,
    inode      INTEGER NOT NULL,
    scanned_ns INTEGER NOT NULL,
    UNIQUE(root_id, rel_path)
);

CREATE TABLE IF NOT EXISTS sections (
    section_id     INTEGER PRIMARY KEY,
    file_id        INTEGER NOT NULL REFERENCES archive_files(file_id) ON DELETE CASCADE,
    network        TEXT NOT NULL,
    station        TEXT NOT NULL,
    location       TEXT NOT NULL,
    channel        TEXT NOT NULL,
    quality        TEXT NOT NULL,
    sample_rate    REAL NOT NULL,
    format_version INTEGER NOT NULL,
    start_ns       INTEGER NOT NULL,
    end_ns         INTEGER NOT NULL,
    byte_offset    INTEGER NOT NULL,
    byte_len       INTEGER NOT NULL,
    timeindex_blob BLOB,
    updated_ns     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS spans (
    span_id     INTEGER PRIMARY KEY,
    section_id  INTEGER NOT NULL REFERENCES sections(section_id) ON DELETE CASCADE,
    network     TEXT NOT NULL,
    station     TEXT NOT NULL,
    location    TEXT NOT NULL,
    channel     TEXT NOT NULL,
    quality     TEXT NOT NULL,
    sample_rate REAL NOT NULL,
    start_ns    INTEGER NOT NULL,
    end_ns      INTEGER NOT NULL,
    updated_ns  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sections_nslc_time
    ON sections(network, station, location, channel, start_ns, end_ns);
CREATE INDEX IF NOT EXISTS idx_sections_file
    ON sections(file_id);
CREATE INDEX IF NOT EXISTS idx_spans_nslc_time
    ON spans(network, station, location, channel, start_ns, end_ns);
CREATE INDEX IF NOT EXISTS idx_spans_updated
    ON spans(updated_ns);
```

Design notes for this schema:

1. `spans` rows hold contiguous segments per `(network, station, location, channel, quality, sample_rate)` inside a section using signed 64-bit nanoseconds since Unix epoch (`NsTime::as_nanos()`), so range predicates (`end_ns >= req_start AND start_ns <= req_end`), `mergegaps`, `merge=samplerate`, `merge=quality`, and `merge=overlap` execute on integer intervals without parsing text lists.
2. `timeindex_blob` stores packed `(i64_timestamp_ns, u64_byte_offset)` little-endian 16-byte pairs generated at a fixed interval (for example every 3600 seconds or 256 KiB), or `NULL` if records are out of time order. When serving `dataselect`, `crust-fdsnws` locates the largest indexed offset with `timestamp_ns <= req_start` and stops reading once `record.start_time > req_end` in monotonic sections.
3. Under SQLite WAL (`https://www.sqlite.org/wal.html`), readers do not block writers and writers do not block readers when `availability.db` resides on a local filesystem (WAL `-shm` relies on shared memory and is unsupported over NFS). `crust-fdsnws` should run one dedicated writer task (holding a `rusqlite::Connection` in `IMMEDIATE` write transactions) alongside a read-only pool (`SQLITE_OPEN_READ_ONLY` connections) serving HTTP handlers.
4. To prevent unbounded `-wal` growth and avoid long-lived reader snapshots pinning old frames, HTTP read handlers must finish `spans`/`sections` queries before streaming miniSEED bytes from archive files (never hold an open SQLite transaction across slow network writes), and the writer task should run periodic `PRAGMA wal_checkpoint(PASSIVE)` (and `TRUNCATE` on idle or clean shutdown).

## Incremental scanning across SDS, BUD, and DLOG layouts

In `plugins/crustarc/src/archive.rs`, `ArchiveLayout` (lines 26-33) defines `Sds`, `Bud`, `Dlog`, and `Custom` layouts (`expand_layout_template` at lines 165-183):

- `Sds`: `<base>/%Y/%n/%s/%c.%t/%n.%s.%l.%c.%t.%Y.%j`
- `Bud`: `<base>/%n/%s/%s.%n.%l.%c.%Y.%j`
- `Dlog`: `<base>/%s/[%l.]%c.%t/%s.%n.%c.%t.%Y.%j.#H#M`

`ArchiveDataStream` appends buffered miniSEED records to the end of active files and flushes periodically. Because archival files are append-only in normal operation, `crust-fdsnws` can index them incrementally without scanning unchanged history:

1. Startup reconciliation walks configured archive roots and compares each file's `(size_bytes, mtime_ns, st_ino)` from `stat()` against `archive_files`. Files matching all three fields are skipped with zero file reads.
2. Append-only fast path: if `inode` matches and `new_size > old_size`, the indexer seeks directly to `old_size`, reads only newly appended bytes, extends or closes the last open section and span for that file if `(N,S,L,C,Q,sample_rate)` matches without a gap, or appends new `sections`/`spans` rows in a single transaction.
3. Rewrite or rotation fallback: if `inode` changed, `new_size < old_size`, or a previously seen file disappeared, delete the `archive_files` row (cascading to `sections` and `spans`) and re-index the file if present.
4. Steady-state incremental updates combine filesystem notifications (`notify` crate watching active year/day directories, prioritizing today's UTC day directory) with debounced batch commits and a low-frequency fallback reconciliation sweep (for example every 30-60 seconds) to catch missed events or read-only mounts.

## Concurrent access to seedcrust ring.bin vs shm:// and slink://

Inspecting `plugins/seedcrust/src/ringbuffer.rs` (`seedcrust@1fbdecf`) settles whether an external process (`crust-fdsnws`) can read `var/data/seedcrust/ring.bin` directly via read-only `mmap`:

1. `RingBuffer` writes a 4096-byte header (`RING_MAGIC = b"SCRING01"`, `RING_VERSION = 1`, `FLAG_DIRTY = 0`, `FLAG_CLEAN = 1`, `data_capacity`, `write_pos`, `oldest_pos`, `next_seq`, `generation`, and CRC-32C over bytes `0..56` at bytes `56..60`; lines 12-18, 520-535, 580-605).
2. During steady-state writes (`RingBuffer::append`, lines 271-394), `RingBuffer` clears `FLAG_CLEAN` to `FLAG_DIRTY` once on the first append after startup (`lines 282-289`) and keeps `write_pos`, `oldest_pos`, and `next_seq` only in process RAM (`self.write_pos`, `self.entries`) until `graceful_shutdown()` (`lines 508-518`). Those header cursors are NOT updated in the `ring.bin` header on every packet.
3. Each slot append writes `SLOT_MAGIC_SKIP` (when wrapping) and `SLOT_MAGIC_WRITING`, copies the 40-byte slot header and payload, issues `fence(Ordering::Release)`, and commits `SLOT_MAGIC_PKCR` using non-atomic `mmap[...].copy_from_slice(...)` (`lines 317-363`) while evicting old `entries` from RAM (`lines 306-315`) without any cross-process seqlock or reader fence.

Because the running writer neither publishes live `write_pos`/`oldest_pos` in the `ring.bin` header nor protects slot eviction against concurrent cross-process readers, mapping `ring.bin` directly from `crust-fdsnws` while `seedcrust` runs would require a full linear scan to find the head and would suffer torn reads and wrap-around overwrite races (undefined behavior under concurrent mutation). Direct cross-process `ring.bin` `mmap` is therefore unsafe unless `ring.bin` were redesigned with atomic header cursors and a per-slot generation seqlock.

Two safe, zero-UB alternatives already exist using `crates/crust-recordstream` (`crates/crust-recordstream/src/lib.rs` lines 1-25, `src/client.rs` lines 38-88):

1. On-demand SeedLink `TIME` query (`slink://` or `slinks://`): when a `fdsnws-dataselect` request has `endtime` newer than the newest indexed `spans.end_ns` (or covers a recent window near wall clock), `crust-fdsnws` opens a bounded `RecordStreamConfig` with `dialup: true`, `batch_mode: true`, `start_time`, and `end_time` to `seedcrust`, deduplicates overlapping records against archive records by `(source_id, start_time, sample_count)`, and streams the stitched miniSEED records. This consumes zero continuous RAM inside `crust-fdsnws` and works seamlessly both co-located and across separate nodes, though `fdsnws-availability` only reflects archived segments unless augmented.
2. Continuous hot-tail RAM ring via `crust-recordstream` (`source = "auto"`): `crust-fdsnws` subscribes continuously over local zero-copy `shm://` (with automatic SeedLink `FETCH` backfill on `OverrunGap`, `StreamOrigin` lines 38-45) or remote `slink://`/`slinks://`, buffering a configurable recent window (for example 5-15 minutes of packets) in an in-process concurrent ring indexed by `SourceId` and `NsTime`. This gives sub-millisecond hot-tail `dataselect` reads and real-time `fdsnws-availability` coverage prior to `crustarc` disk flushes, at the cost of holding that short hot-tail window in `crust-fdsnws` RAM.

Decision ticket #36 should choose whether `crust-fdsnws` uses on-demand SeedLink `TIME` by default with optional continuous hot-tail caching, or continuous `shm://`/`slink://` hot-tail buffering whenever a `seedcrust` endpoint is configured.

## Primary sources

- Local `plugins/seedcrust/src/ringbuffer.rs` (`seedcrust@1fbdecf`): lines 12-65, 100-394, 450-650
- Local `plugins/crustarc/src/archive.rs` (`seedcrust@1fbdecf`): lines 26-49, 165-320
- Local `crates/crust-recordstream/src/lib.rs` and `crates/crust-recordstream/src/client.rs` (`seedcrust@1fbdecf`): lines 1-25, 36-88
- EarthScope `mseedindex` source and SQLite DDL: https://github.com/EarthScope/mseedindex (`src/mseedindex.c`)
- EarthScope `portable-fdsnws-dataselect`: https://github.com/EarthScope/portable-fdsnws-dataselect (`src/portable_fdsnws_dataselect/miniseed.py`)
- SQLite Write-Ahead Logging specification: https://www.sqlite.org/wal.html
