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

- **Layout**: `ringbuffer.path` is a directory of `<first_seq:016x>.seg` files (`segment_bytes`, default 64 MiB) in the existing 40 B slot format. A slot never straddles segments. `meta` holds the epoch, the `next_seq` of the last clean shutdown (`0` while running) and the boot id: an unclean stop across a reboot may have lost Sequences already handed out, so it gets a new epoch; `lock` enforces the single writer.
- **Sealing**: A full segment gets a checksummed `.idx` sidecar with its per-stream summary and one record offset every 512 records. A missing or damaged sidecar, or one that does not match the segment's length, means that segment is rescanned.
- **Durability**: No `msync` or `fsync` while ingesting. `sync_file_range(WRITE)` starts writeback every `flush_interval_ms`; graceful shutdown `fdatasync`s the open segment. After power loss, slots that fail their checksum are skipped.
- **Index**: Per segment only, plus one offset per record of the open segment so live readers seek straight to the head.
- **Restart**: Sidecars for sealed segments, a scan of the open segment alone.
- **Unchanged**: The 64-bit global `Sequence`, v3 24-bit resolution, the ring epoch (a new store, or one that would reuse Sequences, gets a new epoch), `ring_loss` accounting.

## Consequences

- Eviction granularity is one segment: retained data varies between `size_bytes - segment_bytes` and `size_bytes`.
- A legacy `ring.bin` is not read or deleted. The new store has a new epoch, so consumers reset their watermarks.
- Readers go through `pread` and parse the record header of each scanned record. Sealed segments holding none of a client's streams are skipped unread.
