# SeedCrust Marketplace Architecture & Implementation Plan

## 1. Vision & Scope

**SeedCrust** (`kroniz-utab/seedcrust`) is a clean-room, Apache-2.0, 100% pure-Rust multi-plugin **CrustComP Marketplace** for Linux `x86_64` that replaces the SeisComP SeedLink family (`seedlink`, `slarchive`, `slmon`/`slmon2`) while maintaining strict backward compatibility with legacy **SeedLink v3.1** and **miniSEED v2** alongside modern **FDSN SeedLink v4.0** and **miniSEED v3**.

All architectural decisions are locked in [ADR-0001](./adr/0001-owned-crust-mseed-and-canonical-sourceid.md) through [ADR-0006](./adr/0006-marketplace-workspace-recordstream-and-waves.md) and defined using canonical terminology in [GLOSSARY.md](../GLOSSARY.md).

---

## 2. Cargo Workspace & Marketplace Layout

```text
seedcrust/
├── Cargo.toml                     # Workspace (edition 2024, Apache-2.0, resolver = 2)
├── NOTICE                         # EarthScope libmseed 3.1.11 Apache-2.0 attribution
├── marketplace.toml               # Marketplace catalog ("seedcrust", bundle "acquisition")
├── GLOSSARY.md                    # Canonical SeedCrust + inherited CrustComP vocabulary
├── crates/
│   ├── crust-mseed/               # Pure sync #![forbid(unsafe_code)] miniSEED v2/v3 + SourceId + NsTime
│   ├── crust-slink-proto/         # Pure #![forbid(unsafe_code)] SeedLink v3.1 & FDSN v4.0 wire protocol
│   └── crust-recordstream/        # Reusable async RecordStream (shm://, slink://, slinks://, auto)
│                                  # + shared TOPIC_WAVEFORM WaveformEnvelope + OverrunGap backfill
├── plugins/
│   ├── seedcrust/                 # SeedLink v3.1/v4.0 server binary + plugin.toml + defaults.toml
│   ├── crustarc/                  # slarchive replacement binary + plugin.toml + defaults.toml
│   └── crust-watcher/             # slmon2 JSON API monitor binary + plugin.toml + defaults.toml
├── rust/
│   ├── MAP.md                     # Wave claim table, oracle matrix, and benchmark log
│   ├── DECISIONS.md               # ADR index (0001–0006)
│   └── oracles/                   # Thin C oracle wrappers & $rust-anything harnesses
└── docs/
    ├── PLAN.md                    # This roadmap
    ├── adr/                       # Accepted ADRs (0001–0006)
    ├── agents/                    # Issue tracker, triage labels, domain rules
    └── research/                  # Primary-source survey & rust-anything inventory
```

---

## 3. Runtime Topology, SDK Wiring & Plugin Manifests

### 3.1 Co-Located Acquisition vs. Distributed Processing-Only Nodes

- **Acquisition Node**: Installs `crustcomp` + `seedcrust` (plus optionally `crustarc` and `crust-watcher`, or `--bundle acquisition@seedcrust`). `seedcrust` persists incoming records in the segmented Ringbuffer directory `$CRUSTCOMP_ROOT/var/data/seedcrust/ring/`, publishes lock-free `WaveformEnvelope` frames over `$CRUSTCOMP_ROOT/var/run/seedcrust-waveforms.shm` (`crust-ipc` `TOPIC_WAVEFORM`), and serves SeedLink v3.1/v4.0 on TCP `18000` (plus opt-in TLS `18500`).
- **Processing-Only Node (No `seedcrust` Required)**: Installs only `crustcomp` + processing Plugins (or standalone `crustarc`/`crust-watcher`). Consumers import `crust-recordstream` and pull waveforms remotely from the Acquisition Node's `seedcrust` over `slink://acq-host:18000` or `slinks://acq-host:18500` (with optional `AUTH USERPASS`/`JWT` and `ScopeFilter`).
- **All-in-One Node**: Consumers using `crust-recordstream` with `source = "auto"` automatically attach to local `shm://` for zero-copy reads (falling back to local SeedLink `FETCH`/`DATA` backfill on `ReadOutcome::OverrunGap`), or switch to remote `slinks://` with zero code changes.

### 3.2 SDK Wiring & Async Model

- **CrustComP Core stays sync & zero-`tokio`**: Each Plugin is an isolated out-of-process static binary supervised by `crustcompd` (CrustComP ADR-0001). The `seedcrust` workspace standardizes on `tokio` (`rt-multi-thread`, `net`, `io-util`, `sync`, `time`, `signal`), `rustls` / `tokio-rustls`, and `axum` (`crust-watcher`).
- **Control Socket Bridge**: Each Plugin runs `crust_plugin_sdk::PluginRuntime::run()` on a single dedicated OS thread, forwarding `on_reload`, `on_assign_stations`, `on_unassign_stations`, `on_scope_filter`, and `on_shutdown` hooks into Tokio via channels.
- **SDK Dependencies**: Pinned crates.io releases (`crust-config`, `crust-inventory`, `crust-ipc`, `crust-plugin-sdk`, `crust-marketplace` at `0.1.1`, published from `kroniz-utab/crustcomp-sdk`).

### 3.3 Manifest Compatibility & Capabilities

All three Plugins declare `dependencies = []`, `crustcomp_api = "^0.1.0"`, `ipc_proto = "1.0"`, `os = "linux"`, and `arch = "x86_64"` so every Plugin installs standalone without requiring local `seedcrust`:

| Plugin | `dependencies` | `provides` | `consumes` |
| :--- | :---: | :--- | :--- |
| `seedcrust` | `[]` | `["seedlink-server", "waveform-shm"]` | `[]` |
| `crustarc` | `[]` | `[]` | `["waveform-shm", "seedlink-server"]` |
| `crust-watcher` | `[]` | `[]` | `["waveform-shm", "seedlink-server"]` |

`marketplace.toml` groups all three under `[bundles] acquisition = ["seedcrust", "crustarc", "crust-watcher"]`.

---

## 4. Six-Wave `$rust-anything` Implementation Roadmap

All active implementation happens on `development`, promoting to `nightly` (beta) and `stable` (release). Every non-test crate enforces `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]` and passes `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`.

### Wave S1 — Workspace Bootstrap & `crates/crust-mseed` ([Issue #10](https://github.com/kroniz-utab/seedcrust/issues/10))
- Scaffold workspace `Cargo.toml`, `NOTICE`, and `marketplace.toml`.
- Implement `#![forbid(unsafe_code)]`, zero-`tokio` `crust-mseed`: `SourceId`, leap-second-aware `NsTime` (embedded IERS table + override file), zero-copy BE/LE v2+v3 header parser (`B100`/`B1000`/`B1001`/`B2000`/`time_correction`, CRC-32C + `serde_json` extra headers), full legacy decode + modern encode, and `repack_to_v2`/`repack_to_v3`.
- Prove bit-for-bit parity against local read-only `libmseed 3.1.11` via `$rust-anything` (`rust/oracles/`).

### Wave S2 — `crates/crust-slink-proto` & `crates/crust-recordstream` ([Issue #11](https://github.com/kroniz-utab/seedcrust/issues/11), blocked by #10)
- Implement `#![forbid(unsafe_code)]` SeedLink v3.1 & FDSN v4.0 wire codec and client/server state machines verified against EarthScope `libslink 4.4.0` (`globmatch.c`, `genutils.c`, `tests/test_spec_v3.py`, `test_spec_v4.py`, `test_tls.py`).
- Implement `crates/crust-recordstream`: canonical `TOPIC_WAVEFORM` `WaveformEnvelope` framing, unified async `RecordStream` client (`shm://` + `OverrunGap` SeedLink backfill, `slink://`, `slinks://`, `auto`), reconnect backoff, and legacy + `#V2` State File reader/writer.

### Wave S3 — `plugins/seedcrust` ([Issue #12](https://github.com/kroniz-utab/seedcrust/issues/12), blocked by #11)
- Unified persistent segmented Ringbuffer (a directory of segment files under `var/data/seedcrust/ring/`, appended with plain writes and evicted a segment at a time, 64-bit monotonic `Sequence`, crash-safe index rebuild; [ADR-0014](adr/0014-segmented-ringbuffer-storage.md)) and non-blocking SPMC `ShmRingWriter` egress (`var/run/seedcrust-waveforms.shm`).
- Dual-version TCP `18000` + opt-in `tokio-rustls` TLS `18500` server with `AUTH USERPASS|JWT`, v3->v2 repacking, and strict `ScopeFilter`/`AssignStations` live enforcement.
- Native `Driver` trait (`chain`, `mseedscan`, `mseedfifo`) + opt-in clean-room `fd 63` `legacy_pipe` Driver (`PluginMSEEDPacket`/`PluginLogPacket`, verified against `reference/seedlink/libs/plugin/plugin.c`).

### Wave S4 — `plugins/crustarc` ([Issue #13](https://github.com/kroniz-utab/seedcrust/issues/13), blocked by #11)
- Full `slarchive 1.8-sc3` parity (`SDS`/`BUD`/`DLOG`/`-A`, `-B`, `RLIMIT_NOFILE` idle-FD halving eviction, `-Fi`/`-Fc` Overlap Filters, stream selectors) in both CrustComP TOML daemon mode and `slarchive`-compatible CLI mode.
- Consume via `crust-recordstream` (`shm://` + automatic SeedLink backfill on `OverrunGap` or remote `slink://`/`slinks://`), enforcing flush-before-atomic-rename durability for legacy + `#V2` State Files.

### Wave S5 — `plugins/crust-watcher` ([Issue #14](https://github.com/kroniz-utab/seedcrust/issues/14), blocked by #11)
- Universal SeedLink v3/v4 + optional local `shm://` ingestion defaulting to all stations + multi-target `[[targets]]` filtering and atomic `state.json` persistence.
- `slmon2` 3-latency calculations, channel-band priority (`HH > BH > SH > EH > LH > other`), worst-channel `Station Rollup`, `MmapInventory` coordinate enrichment, and `ScopeFilter`/`AssignStations` filtering.
- `axum` HTTP JSON API (`/healthz`, `/api/v1/{summary,stations,stations/{net}_{sta},streams,gaps}`), opt-in Prometheus `/metrics` (disabled by default), and optional Bearer / `X-API-Key` / CORS.

### Wave S6 — Marketplace Packaging, Supervisor E2E & Benchmarks ([Issue #15](https://github.com/kroniz-utab/seedcrust/issues/15), blocked by #12, #13, #14)
- `crustcomp plugin pack` `.tar.zst` archives, `marketplace.toml` SHA-256 + Ed25519 signing flow, and standalone + `--bundle acquisition` install verification.
- End-to-end `crustcompd` Supervisor tests covering co-located acquisition (`seedcrust` -> `shm://` -> `crustarc` + `crust-watcher`), live `reload`/`SetScope`/`AssignStations`, and a distributed processing-only node pulling over `slinks://` without `seedcrust` installed.
- Stripped release binary size, idle `VmRSS`, and sustained throughput measurements recorded in [rust/MAP.md](../rust/MAP.md).
