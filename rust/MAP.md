# SeedCrust Marketplace Implementation Map

**Goal:** Build the **SeedCrust Marketplace** (`kroniz-utab/seedcrust`), an Apache-2.0, 100% pure-Rust, Linux `x86_64` multi-plugin CrustComP Marketplace providing real-time seismic waveform acquisition (`seedcrust`), archiving (`crustarc`), and JSON latency monitoring (`crust-watcher`), backed by three reusable pure-Rust library crates (`crust-mseed`, `crust-slink-proto`, `crust-recordstream`).

## Reference Oracles (Strictly Read-Only)

- EarthScope `libmseed 3.1.11` (`6354706`): `/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed/` (never modify `/home/utabdev/seis-project/seiscomp`)
- EarthScope `libslink 4.4.0` (`edd0a78`): `reference/libslink/` (gitignored; 12 core C units + 19 upstream tests; skip vendored `mbedtls/`)
- `SeisComP/seedlink` (`18ae5c5`): `reference/seedlink/` (gitignored; `apps/seedlink/`, `apps/3rd-party/slarchive/`, `apps/3rd-party/slinktool/`, `libs/plugin/plugin.c`, `plugins/{chain,mseedscan,mseedfifo}_plugin/`)
- `SeisComP/extras` (`37e6c1d`): `reference/extras/slmon/apps/slmon/` (gitignored; `myconfig.py`, `slclient.py`, `slmon2.py`)

## Index

- Domain Glossary: [GLOSSARY.md](../GLOSSARY.md)
- Accepted ADRs (`0001`–`0006`): [DECISIONS.md](./DECISIONS.md)
- Architecture & Wave Roadmap: [PLAN.md](../docs/PLAN.md)
- Primary-Source Research:
  - [seedlink-family-survey.md](../docs/research/seedlink-family-survey.md)
  - [rust-anything-inventory.md](../docs/research/rust-anything-inventory.md)
- Wayfinder Planning Map: [Issue #1](https://github.com/kroniz-utab/seedcrust/issues/1)

## Implementation Waves & Unit Claim Table

| Wave | Issue | Crate / Plugin | Depends On | `$rust-anything` / Oracle Strategy | Status | Notes |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| **S1** | [#10](https://github.com/kroniz-utab/seedcrust/issues/10) | Workspace + `crates/crust-mseed` | — | Direct C-ABI bridge (`crc32c.c`, `lookup.c`, `packdata.c`, `genutils.c`, `unpack.c`, `parseutils.c`) + thin wrappers under `rust/oracles/mseed-oracle/` (`csrc/oracle_wrappers.c` for `unpackdata.c` & `pack.c`) against read-only `libmseed 3.1.11` (skip `yyjson.c` -> `serde_json`) | `done` | Workspace `Cargo.toml`, `NOTICE`, `marketplace.toml`, and `#![forbid(unsafe_code)]` zero-`tokio` `crates/crust-mseed` (`SourceId`, `NsTime` + IERS table/override, zero-copy BE/LE v2+v3 header parser with B100/B1000/B1001/B2000/`time_correction`/CRC-32C/`serde_json`, full legacy decode + modern encode + `repack_to_v2`/`v3`) verified bit-for-bit against `libmseed 3.1.11` |
| **S2** | [#11](https://github.com/kroniz-utab/seedcrust/issues/11) | `crates/crust-slink-proto` + `crates/crust-recordstream` | S1 (#10) | Direct C-ABI bridge on `reference/libslink/{globmatch.c,genutils.c,payload.c}` + `rust/oracles/slink-oracle/` (`csrc/slink_oracle_wrappers.c`), compliance tests mirroring `tests/{test_spec_v3.py,test_spec_v4.py,test_tls.py,test_statefile.c}` (skip `mbedtls/` -> `rustls`) | `done` | `#![forbid(unsafe_code)]` SeedLink v3.1 & FDSN v4.0 wire codec + reusable async `RecordStream` (`shm://` + `OverrunGap` backfill, `slink://`, `slinks://`, `auto`) + shared `WaveformEnvelope` + atomic `#V2`/legacy `StateFile` |
| **S3** | [#12](https://github.com/kroniz-utab/seedcrust/issues/12) | `plugins/seedcrust` | S2 (#11) | `libs/plugin/plugin.c` (`4/9` bridgeable `fd 63` LP64 oracle), `mseedscan_plugin/seedutil.c` (`3/3` bridgeable), black-box TCP/TLS & `libslink` client differential replay (`apps/seedlink` & `chain_plugin` are C++) | `done` | Unified persistent `mmap` Ringbuffer (`ring.bin`), SPMC `shm://` egress, TCP `18000` + opt-in TLS `18500`, `AUTH USERPASS|JWT`, `ScopeFilter`/`AssignStations`, `chain`/`mseedscan`/`mseedfifo` Drivers, opt-in `fd 63` `legacy_pipe` Driver (`plugin-oracle`) |
| **S4** | [#13](https://github.com/kroniz-utab/seedcrust/issues/13) | `plugins/crustarc` | S2 (#11) | Black-box differential filesystem/statefile/FD-eviction replay against `reference/seedlink/apps/3rd-party/slarchive/src/{slarchive.c,dsarchive.c,archive.c}` (replace `uthash.h` with `HashMap`/`indexmap`) | `done` | `SDS`/`BUD`/`DLOG`/`-A` layouts, `-B` buffering, `RLIMIT_NOFILE` eviction, `-Fi`/`-Fc` Overlap Filters, `shm://` + SeedLink backfill via `crust-recordstream`, legacy+`#V2` atomic State File, TOML daemon + `slarchive` CLI flags |
| **S5** | [#14](https://github.com/kroniz-utab/seedcrust/issues/14) | `plugins/crust-watcher` | S2 (#11) | Python unit recording on `slclient.py`/`myconfig.py` + fixture-driven `INFO STREAMS` differential tests against `slmon2.py` | `done` | `axum` HTTP JSON API (`/healthz`, `/api/v1/{summary,stations,stations/{net}_{sta},streams,gaps}`), opt-in `/metrics` (disabled by default), `MmapInventory` coords, `ScopeFilter`, `slmon2` 3-latency/worst-channel rollup, optional Bearer/`X-API-Key`/CORS, atomic `state.json` |
| **S6** | [#15](https://github.com/kroniz-utab/seedcrust/issues/15) | Packaging, Supervisor E2E & Benchmarks | S3 (#12), S4 (#13), S5 (#14) | `crustcomp plugin pack` + `crustcompd` Supervisor E2E (co-located `shm://` & remote processing-only `slinks://` without `seedcrust`) + footprint measurements | `done` | `scripts/package-marketplace.sh` (`.tar.zst` + SHA-256 + optional Ed25519 `--sign-key`), `marketplace.toml` (`acquisition` Bundle), `rust/e2e/` Supervisor & distributed E2E suite, stripped binary sizes, idle `VmRSS`, and `ringbuffer` + `shm://` throughput |

## Benchmarks & Footprint Log (Populated in Wave S6)

| Binary | Stripped Size (bytes) | Idle `VmRSS` (KiB) | Notes |
| :--- | :---: | :---: | :--- |
| `seedcrust` | `5303088` | `23592` | Ringbuffer backed by file `mmap` (`ring.bin`), `dist/seedcrust-0.1.0.tar.zst` = `2216378` bytes |
| `crustarc` | `4258888` | `5132` | `shm://` + SeedLink backfill, `dist/crustarc-0.1.0.tar.zst` = `1736963` bytes |
| `crust-watcher` | `4693296` | `6172` | `axum` JSON API, `/metrics` disabled by default, `dist/crust-watcher-0.1.0.tar.zst` = `2024656` bytes |

- **Sustained `RingBuffer` + `shm://` ingestion throughput (`--release`, 50,000 x 512 B Steim2 miniSEED v2 records):** `237760.1 records/sec` (`210.296 ms` elapsed; `32 MiB` `ring.bin`, `4096 x 4352 B` `ShmEgress`).

## Explicitly Out of Scope (v0.1)

- Non-Linux or non-`x86_64` targets (aligned with CrustComP ADR-0005).
- Production C FFI bindings to `libmseed` or `libslink` (C sources are oracle/test reference only).
- Modifying `/home/utabdev/seis-project/seiscomp` (strictly read-only).
- Hardware digitizer Drivers (`q330`, `reftek`, `scream`, `ewexport`, `serial`) and FIR `StreamProcessor` raw-sample decimation (`PluginRawData*`).
- B2000 ECDSA archive signature verification (`-Cs warn|skip`) in `crustarc` (deferred post-v0.1).
- Static HTML dashboard generation or interactive web SPA frontend in `crust-watcher`.
- Non-SeedLink CrustComP Plugins (`crust-bus`, `crust-coord`, `crust-scope`, processing Plugins).
