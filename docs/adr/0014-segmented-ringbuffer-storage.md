---
status: accepted
---

# Segmented Ringbuffer storage

Amends the storage section of [ADR-0004](0004-seedcrust-ringbuffer-shm-egress-and-drivers.md). The `Ringbuffer` is a directory of fixed-size segment files holding one global log, not a single `mmap`'d `ring.bin`. It is appended with plain writes and the oldest segment is deleted whole when the size budget is exceeded, as SeisComP's `FileStore` does per station. The design is clean-room: no SeisComP (AGPL) code.

## Considered Options

- **Compact the per-packet index and keep `ring.bin`**: Rejected because heap and restart time still grow with the number of packets (about 110 B of RssAnon per 512 B packet, 59 s restart scan at 4 GiB).
- **Segment files per station, as SeisComP**: Rejected because a single rotational disk would write to about 1,300 files at once, wildcard backfill would become a random-read merge across every station, and ADR-0004's file and descriptor pressure returns.
- **One segmented global log (Chosen)**: Appends and backfill stay sequential, and RAM and restart time scale with segments and streams.

## Decision Details

- **Layout**: `ringbuffer.path` is a directory of `<first_seq:016x>.seg` files (`segment_bytes`, default 64 MiB) in the existing 40 B slot format. A slot never straddles segments. `meta` holds the epoch, the `next_seq` of the last clean shutdown (`0` while running) and the boot id: the epoch survives an unclean stop only when the stored and the current boot id are both known and equal, because a reboot may have lost Sequences already handed out; `lock` enforces the single writer.
- **Sealing**: A full segment gets a checksummed `.idx` sidecar with its per-stream summary and one record offset every 512 records. A missing or damaged sidecar, or one that does not match the segment's length, means that segment is rescanned.
- **Durability**: No `msync` or `fsync` while ingesting. `sync_file_range(WRITE)` starts writeback every `flush_interval_ms`; graceful shutdown refuses further appends and `fdatasync`s every retained segment before writing the clean marker. A retained segment that is missing fails the shutdown, and so does passing the 8 s budget (inside the Supervisor's 15 s stop grace) with segments still to sync: no marker is written, so the next start is unclean, which keeps the epoch in the same boot. Sealed segments' writer descriptors are not kept open until then, so a writeback error on one may go unseen by that sync. After power loss, slots that fail their checksum are skipped.
- **Index**: Per segment only, plus one offset per record of the open segment so live readers seek straight to the head.
- **Reads**: The ring lock covers only the plan (which segments, which byte ranges, which streams). Opens and `pread`s run outside it on a blocking thread, and a backfill keeps its offset and segment descriptor between batches. A finite `FETCH` reads nothing past its snapshot end. A segment evicted meanwhile ends the read before it, so the next one reports `ring_loss`. Any other open or read failure, including a segment that is still indexed but missing or shorter than its indexed length, is an error: the `SeedLink` session is closed without `END`, and the client retries from its last Sequence.
- **Restart**: Sidecars for sealed segments, a scan of the open segment alone.
- **Unchanged**: The 64-bit global `Sequence`, v3 24-bit resolution, the ring epoch (a new store, or one that would reuse Sequences, gets a new epoch), `ring_loss` accounting.

## Consequences

- Eviction granularity is one segment: retained data varies between `size_bytes - segment_bytes` and `size_bytes`.
- A segment that cannot be deleted stays counted and is retried at the next append, so the ring can run over budget meanwhile.
- A segment that stays unreadable stops backfill at that point until it is evicted.
- A v3 resume does not detect a hole inside the open or a sealed segment: reading starts at the next record.
- Each stalled reader can keep one evicted segment allocated, so several can hold the disk above budget.
- Replay parses and checksums every record it reads. On a 1 GiB ring in the page cache it delivers about a quarter of the `mmap` ring's rate (0.47 M against 1.8 M records/s), still hundreds of times the ingest rate.
- A legacy `ring.bin` is not read or deleted. The new store has a new epoch, so consumers reset their watermarks.
- Readers go through `pread` and parse the record header of each scanned record. Sealed segments holding none of a client's streams are skipped unread.
