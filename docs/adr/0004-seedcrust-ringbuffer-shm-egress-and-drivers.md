---
status: accepted
---

# `seedcrust` Unified Persistent Ringbuffer, `shm://` Egress, and Internal `Driver` Architecture

`seedcrust` replaces SeisComP's per-station segment directory tree and external-process-first plugin model with a unified persistent `mmap` Ringbuffer, non-blocking `crust-ipc` `shm://` waveform egress, and compiled native Rust `Driver` backends plus an opt-in clean-room `fd 63` Legacy Shim.

The storage of the Ringbuffer (a single `mmap`'d `ring.bin`) is amended by [ADR-0014](0014-segmented-ringbuffer-storage.md).

## Considered Options

- **Per-station segment files (`filebase/<STA>/segments/`)**: Rejected because it creates thousands of files and file-descriptor pressure on 2,000+ station nodes and complicates variable-length miniSEED v3 storage.
- **TCP-only distribution to local CrustComP Plugins**: Rejected because CrustComP ADR-0002 already provides a lock-free `mmap` `ShmRingWriter`/`ShmRingReader` data plane (`crust-ipc`) eliminating serialization and socket copies for co-located Plugins.
- **Unified `mmap` Ringbuffer + `shm://` SPMC egress + native `Driver` trait (Chosen)**: Eliminates FD sprawl, supports both 512 B v2 and variable-length v3 records natively, and decouples slow downstream consumers from ingestion.

## Decision Details

- **Persistent Ringbuffer (`$CRUSTCOMP_ROOT/var/data/seedcrust/ring.bin`)**: Fixed configurable size (default `256 MiB`), monotonic 64-bit global `Sequence` (exposed verbatim in v4 and as `seq & 0xFF_FFFF` in v3), framed variable-length entries supporting miniSEED v2 and v3, atomic metadata persistence on shutdown, and crash-safe scan rebuild of the in-memory per-station `SourceId` time/sequence index on startup.
- **Zero-copy `shm://` egress**: Every ingested record (envelope containing canonical `SourceId`, 64-bit `Sequence`, format version `v2`/`v3`, and raw miniSEED bytes) is published via `crust_ipc::ShmRingWriter` (`TOPIC_WAVEFORM`) at `$CRUSTCOMP_ROOT/var/run/seedcrust-waveforms.shm` (configurable slot count and capacity, e.g. `4096 x 4352 B`) with zero backpressure on `seedcrust`.
- **Internal `Driver` trait & v0.1 native Drivers**: Bounded-channel lifecycle trait (`start` / `stop`, with reload and station-scope updates driven by `SeedcrustService::reload`, `PluginHooks::on_reload`, and `on_assign_stations`) shipping with three native Rust Drivers: `chain` (upstream SeedLink v3.1/v4.0 cascade with statefile, TLS/auth, exponential backoff), `mseedscan` (recursive filesystem miniSEED v2/v3 scanner), and `mseedfifo` (POSIX named FIFO reader).
- **Opt-in `fd 63` Legacy Shim (`legacy_pipe` Driver)**: Clean-room implementation of the documented 60-byte LP64 `PLUGIN_FD` (`63`) wire framing for `PluginMSEEDPacket` (`13`) and `PluginLogPacket` (`12`), disabled unless configured. `PluginRawData*` (`8..=11`) packets are cleanly rejected/logged as unsupported in v0.1 (FIR `StreamProcessor` is out of scope).

## Consequences

- `seedcrust` runs with a bounded, predictable file-descriptor count regardless of station count.
- Co-located `crustarc`, `crust-watcher`, and future processing Plugins consume waveforms lock-free over `shm://` while remaining isolated from crashes or stalls.
- Operators migrating from SeisComP can keep existing miniSEED-emitting external plugins running via `legacy_pipe` without blocking v0.1 adoption.

## Correction, 2026-12-28

This record calls the Legacy Shim a "clean-room implementation". It is not: upstream source was available and read during development. See [PROVENANCE.md](../../PROVENANCE.md).
