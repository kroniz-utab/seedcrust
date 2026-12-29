---
status: accepted
---

# Pluggable SQL Availability Index (`AvailabilityIndexDriver`), `fdsnws-availability` v1.0, and Hot-Cold `fdsnws-dataselect` v1.1

`crust-fdsnws` eliminates SeisComP's external `scardac` daemon and mandatory RDBMS coupling by embedding a pluggable SQL `AvailabilityIndexDriver` and serving whole-record miniSEED waveforms via byte-range archive reads joined seamlessly with live `seedcrust` data through `crates/crust-recordstream`.

## Considered Options

- **Invoke `scardac` or shell out to `mseedindex` C binaries**: Rejected because external C binaries reintroduce operational coupling, schema translation overhead, and uncoordinated locking.
- **Directly `mmap` `var/data/seedcrust/ring.bin` from `crust-fdsnws`**: Rejected because `seedcrust` (`plugins/seedcrust/src/ringbuffer.rs`) keeps live `write_pos`/`oldest_pos` in RAM until `graceful_shutdown()` and performs non-atomic slot overwrites without a cross-process seqlock, causing torn reads and UB under concurrent access.
- **Pluggable SQL `AvailabilityIndexDriver` (`sqlx`) + `crust-recordstream` Hot-Cold Stitching (Chosen)**: Uses pure-Rust `sqlx` (`tls-rustls-ring-webpki`) over a normalized three-table schema (`archive_files`, `sections`, `spans`) and safe `crust-recordstream` (`slink://`/`slinks://`/`shm://`) hot-tail access.

## Decision Details

- **Pluggable `AvailabilityIndexDriver` (`[index].database_url`)**:
  - Defaults to `sqlite://var/data/crust-fdsnws/availability.db` (SQLite WAL, `synchronous = NORMAL`, `busy_timeout = 5000`, single writer task + read-only connection pool; read queries complete before HTTP body streaming begins).
  - Supports external PostgreSQL (`postgres://`, `postgresql://`) and MySQL/MariaDB (`mysql://`, `mariadb://`) via runtime `sqlx` queries (zero compile-time `query!` macros, zero C `libpq`/`libmysqlclient` dependencies).
  - Normalized schema stores `archive_files` `(root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns)`, `sections` (contiguous NSLC+quality runs with `byte_offset`, `byte_len`, and sparse 16-byte `(i64_ns, u64_offset)` `timeindex_blob` every `subindex_secs = 3600`), and `spans` (contiguous `i64` `NsTime` nanosecond segments per quality and sample rate).
  - Non-blocking background startup reconciliation walks `[[archives]]` roots (`SDS`, `BUD`, `DLOG`, custom templates), skipping unchanged `(size_bytes, mtime_ns, inode)`, scanning only appended bytes when `inode` matches and `size` grew, and combining `notify` watches on active UTC day directories with a 60s fallback sweep.
- **Hot-Cold Stitching & Deduplication**:
  - Default mode issues bounded on-demand SeedLink `TIME` queries via `crates/crust-recordstream` (`slink://` or `slinks://`) whenever a `dataselect` request's `endtime` exceeds indexed `spans.end_ns` (respecting configurable `realtime_gap_secs`, default `0`).
  - Opt-in `[realtime].hot_cache_secs > 0` runs a continuous `crust-recordstream` subscription (`source = "auto"` over local `shm://` with `OverrunGap` SeedLink backfill) feeding an in-memory hot-tail ring for sub-millisecond hot reads and live availability.
  - Overlapping cold/hot records are deduplicated by `(source_id, start_time_ns, sample_count, format_version)` with archival records always winning.
- **`fdsnws-availability` v1.0 & `/fdsnws/ext/availability/1/*` Alias**:
  - Full compliance across `/query`, `/queryauth`, `/extent`, `/extentauth`, and optional `/fdsnws/ext/availability/1/*` alias (`ext_availability_alias = true` default).
  - Supports `merge=samplerate,quality,overlap` (returning `400` if `overlap` is passed on `/extent*`), `mergegaps >= 0.0`, all five `orderby` modes, `limit`, `show=latestupdate`, and `includerestricted = false` default.
  - Formats: `text` (whitespace-aligned, `--` for empty locations), `geocsv` (`#dataset: GeoCSV 2.0` with clean pipe delimiters), `json` (matching `fdsnws-availability-1.0.schema.json` with numeric `"version": 1.0`), and headerless `request`. `/query*` truncates spans to `[starttime, endtime]`; `/extent*` remains untruncated.
- **`fdsnws-dataselect` v1.1 Streaming & Limits**:
  - Serves whole archival miniSEED v2 (`application/vnd.fdsn.mseed`, `Content-Disposition: attachment`) by default, repacking v3 sources via `crust_mseed::repack_to_v2_records`. Opt-in miniSEED v3 (`application/vnd.fdsn.mseed3`) is served when `[services].allow_miniseed3 = true` and requested via `format=miniseed3`/`mseed3` or `Accept: application/vnd.fdsn.mseed3`.
  - Native `quality` (default `B` meaning best available `D|R|Q|M`, never literal `'B'`), `minimumlength >= 0.0`, and `longestonly` pruning execute at the SQL `spans` level before disk seeks.
  - Enforces `[limits]`: `dataselect_max_bytes = 536_870_912` (`512 MiB` -> `413` citing the limit), `dataselect_max_post_lines = 10_000`, `max_post_body_bytes = 2_097_152` (`2 MiB`), `dataselect_stream_chunk_bytes = 65_536` (`64 KiB`), and `max_concurrent_dataselect = 32` (`503` + `Retry-After`).

## Consequences

- Operators get real-time availability and byte-offset seeks out of the box with zero external daemons, while retaining SQL portability to PostgreSQL or MariaDB/MySQL via a single URL setting.
- SeisComP bugs (broken `POST /availability/1/query`, `quality=B` ambiguity, 1000-extent truncation, and non-updating `jitter`) are prevented by design.
