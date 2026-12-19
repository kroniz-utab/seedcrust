---
status: accepted
---

# `crustarc` `slarchive` Parity, Dual Ingestion, and State Recovery Contract

`crustarc` replaces `SeisComP/seedlink` `slarchive` (`1.8-sc3`) as an independently installable CrustComP Plugin offering full `slarchive` archive-layout and operational parity alongside zero-copy `shm://` local ingestion with automatic gap-free SeedLink backfill.

## Considered Options

- **`shm://`-only archiver**: Rejected because operators also archive from remote or legacy third-party SeedLink servers without a local `seedcrust` instance.
- **SeedLink-TCP-only archiver**: Rejected because co-located CrustComP deployments benefit from zero-copy `shm://` ingestion while retaining SeedLink for backfill.
- **Dual ingestion (`shm://` + SeedLink backfill) & full `slarchive` parity (Chosen)**: Delivers zero-copy local archiving with zero-data-loss overrun recovery and full drop-in remote compatibility.

## Decision Details

- **Archive layouts & operational parity**: Supports `SDS` (all record types), `BUD` (waveform `D` only), `DLOG`, and custom `-A` path templates (`%` defining and `#` non-defining specifiers, multiple simultaneous outputs); configurable write buffering (`-B`, default 512 KiB); `RLIMIT_NOFILE` raise with idle-FD halving eviction (`-i`, default 300s); `-Fi[:overlap]` and `-Fc[:overlap]` (2s default) Overlap Filters; and stream selectors (`-S`/`-l`). Driven via CrustComP layered TOML config in daemon mode plus `slarchive`-compatible CLI flags for standalone use and black-box differential replay.
- **Dual ingestion & gap-free `OverrunGap` recovery**: When consuming co-located `seedcrust` via `shm://`, any `ReadOutcome::OverrunGap { missed }` automatically triggers a bounded local SeedLink `FETCH`/`DATA` backfill from the last archived `Sequence`, replaying missed records before resuming `shm://` streaming. While the backfill runs, `shm://` records are buffered in order (bounded by `queue_records`, with a 64 MiB payload cap) and delivered after it, so the ring is drained instead of being left to lap. Also runs standalone against any remote SeedLink v3.1/v4.0 TCP/TLS server via `crust-slink-proto`.
- **State File compatibility & durability**: Reads both legacy (`NET STA Seq [YYYY,MM,DD,HH,MM,SS]`) and `libslink` `#V2` (`#V2 StationID Sequence [Timestamp]`) State Files for drop-in migration; writes `#V2` by default (with an optional legacy format toggle). Strictly preserves `slarchive`'s durability order: flush all open archive write buffers to disk -> write `.tmp` -> `fsync` -> atomic `rename`.
- **Deferred B2000 ECDSA (`-Cs` / `-certs`)**: Deferred to post-v0.1 to avoid adding X.509/ECDSA certificate-store complexity in v0.1 (`-Cs ignore` accepted as default; `warn`/`skip` return a clear unsupported error until implemented in pure Rust).

## Consequences

- Existing `slarchive` deployments can migrate directly using their existing SDS/BUD directories and legacy State Files without data gaps.
- Local `shm://` stalls never cause silent archive gaps because `OverrunGap` automatically heals via SeedLink backfill.
- Differential replay tests can compare `crustarc` output directory trees and State Files directly against reference `slarchive`.
