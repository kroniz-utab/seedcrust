# SeedCrust Handoff & Context

**Target Repository:** `kroniz-utab/seedcrust` (`/home/utabdev/seis-project/seedcrust`)
**Role:** Clean-room, Apache-2.0, ultra-lightweight **SeedLink v3.1 & FDSN v4.0 seismic data acquisition server Plugin** written in Rust (edition `2024`) for Linux `x86_64`, built for the **CrustComP** modular platform (`kroniz-utab/crustcomp`).

This handoff consolidates all SeedCrust design context, primary-source protocol research, and CrustComP Core integration contracts previously parked in `crustcomp`.

---

## 1. Local Workspace & Reference Repositories

- **SeedCrust (this repo):** `/home/utabdev/seis-project/seedcrust` (`origin`: `https://github.com/kroniz-utab/seedcrust.git`, no initial commits yet; contains `AGENTS.md`, `CLAUDE.md`, `docs/agents/`).
- **CrustComP Core & Plugin SDK (sibling repo):** `/home/utabdev/seis-project/crustcomp` (active branch: `development`, clean-room Apache-2.0 Rust platform).
- **SeisComP Reference Checkout (READ-ONLY — never modify):** `/home/utabdev/seis-project/seiscomp` (`v7.5.0`), which includes bundled Apache-2.0 `libmseed 3.1.11` at:
  `/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed/`
- **Moved Primary-Source Research Doc:** [docs/research/seedlink-protocol-and-mseed.md](file:///home/utabdev/seis-project/seedcrust/docs/research/seedlink-protocol-and-mseed.md) — covers SeedLink v3.1 (`520`-byte `"SL"` frames) vs. FDSN SeedLink v4.0 (`17`-byte `"SE"` little-endian frames), `SeisComP/seedlink` & `slmon` internals, `libmseed 3.1.11` (`rust-anything 3.3.0` static analysis), and Rust crate evaluation (`miniseed-rs`, `seedlink-rs-protocol`, `stationxml-rs`, `mseedio`).

---

## 2. CrustComP Core Platform Contract (What Already Exists)

Per CrustComP **ADR-0001** through **ADR-0009**, SeedCrust is an **out-of-process static Rust Plugin** managed by `crustcompd` (Supervisor) and distributed via a Plugin Marketplace (`marketplace.toml` + `plugin.toml` in a `.tar.zst` archive).

Full authoring specification in CrustComP: [crustcomp-plugin-authoring/SKILL.md](file:///home/utabdev/seis-project/crustcomp/docs/agent-pack/crustcomp-plugin-authoring/SKILL.md).

### 2.1 Core Workspace Crates Available to Depend On

From `/home/utabdev/seis-project/crustcomp/Cargo.toml` (edition `2024`, license `Apache-2.0`):
- **`crust-plugin-sdk`** (`crates/crust-plugin-sdk`):
  - `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]` — all non-test production code must forbid panics.
  - `PluginContext::load("seedcrust")` / `load_with_root(root, "seedcrust")`: resolves `$CRUSTCOMP_ROOT` (default `~/.crustcomp`), merges the 6-layer TOML config (`plugins/seedcrust/defaults.toml` -> `etc/global.toml` -> `etc/plugins/seedcrust.toml` -> `Binding Profile`s -> `Station Binding` -> CLI `--set`), and maps `var/cache/inventory.rkyv` read-only via `MmapInventory`.
  - `ctx.reload()` re-resolves config layers and atomically remaps `inventory.rkyv`.
  - `ctx.cached_station_tags(network, station)` and `ctx.station_tags(&StationId)` expose generic station `tags`.
  - `PluginHooks`: `on_reload`, `on_assign_stations(generation, stations)`, `on_unassign_stations(generation, stations)`, `on_scope_filter(rules)`, `allows_station(rules, network, station, tags)`, `on_shutdown`.
  - `PluginRuntime::with_hooks(ctx, Box::new(hooks))`: binds `$CRUSTCOMP_ROOT/var/run/seedcrust.sock`, handles `SIGTERM`/`SIGINT`, and services `ControlRequest` RPCs (`Ping`, `Health`, `Status`, `InventoryStats`, `Reload`, `AssignStations`, `UnassignStations`, `SetScope`, `VisibleStations`, `Shutdown`).
  - `runtime.visible_stations()`: intersects `Inventory` with active `assigned_stations` (fencing generations for standalone or `crust-coord` Orchestrator mode) and active `Scope` rules (`ScopeFilter` / `ScopeProvider`).
  - `log_structured(level, "seedcrust", msg)`: emits structured JSON lines to stdout captured by `crustcompd` into `var/log/seedcrust.log`.
- **`crust-ipc`** (`crates/crust-ipc`):
  - Wire magic `IPC_MAGIC = b"CRST"`, version constants `IPC_PROTO_MAJOR = 1`, `IPC_PROTO_MINOR = 0` (major mismatch fails fast with `IpcError::IncompatibleProtocol`).
  - Control/low-rate events via UDS (`var/run/<plugin>.sock`, `connect_uds` / `accept_uds`, `TOPIC_CONTROL_REQ`, `TOPIC_CONTROL_RESP`, `TOPIC_HEARTBEAT`, `TOPIC_EVENT`).
  - High-throughput waveforms via lock-free `mmap` shared-memory ringbuffer (`shm://<path>`, `ShmRingWriter` / `ShmRingReader`, `TOPIC_WAVEFORM`).
  - Remote peer TLS framing (`connect_tls` / `accept_tls`, `FrameConn`).
- **`crust-inventory`** (`crates/crust-inventory`):
  - `MmapInventory`, `DirectInventory`, `InventoryReader`, `StationView`, `ChannelView`, `NetworkView`, native parsers for StationXML, SC3ML, and Dataless SEED.
- **`crust-config`** (`crates/crust-config`):
  - `CrustRoot`, `ResolveRequest`, `ResolvedConfig`, `StationId`, `resolve_config`.

### 2.2 Packaging & Compatibility Gate (`plugin.toml`)

Every `.tar.zst` Plugin archive built with `crustcomp plugin pack` must contain `plugin.toml`, optional `defaults.toml`, and the static executable at `entrypoint`:

```toml
name = "seedcrust"
version = "0.1.0"
description = "Clean-room SeedLink v3.1 & FDSN v4.0 waveform acquisition server Plugin"
entrypoint = "seedcrust"
crustcomp_api = "^0.1.0"
ipc_proto = "1.0"
os = "linux"
arch = "x86_64"
dependencies = []
provides = ["waveform-acquisition", "seedlink-v3", "seedlink-v4"]
consumes = []
```

Quick scaffolding helper from `crustcomp`:
- `crustcomp plugin new seedcrust [--out <dir>] [--sdk-path /home/utabdev/seis-project/crustcomp/crates/crust-plugin-sdk]`
- `crustcomp plugin pack <plugin_dir> [--bin <path-to-binary>] [--out seedcrust-0.1.0.tar.zst]`

---

## 3. Canonical Domain Vocabulary & Core ADRs to Honor

Follow [crustcomp/GLOSSARY.md](file:///home/utabdev/seis-project/crustcomp/GLOSSARY.md) in code, config keys, CLI/RPC names, and docs so `seedcrust` aligns cleanly with CrustComP:
- **Plugin** (not module/addon/extension): `seedcrust` itself as an installable out-of-process binary under `$CRUSTCOMP_ROOT/plugins/seedcrust/`.
- **Driver** (not plugin/adapter): internal acquisition protocol or digitizer backend compiled inside `seedcrust` (e.g., `caps`, `serial`, `tcp`, `q330`, `reftek`, `fdsnws`, `pipe`).
- **Supervisor**: `crustcompd`.
- **Inventory**: metadata under `$CRUSTCOMP_ROOT/etc/inventory/` (`var/cache/inventory.rkyv`).
- **Station Binding** / **Binding Profile**: per-station (`etc/bindings/stations/<NET>_<STA>.toml`) and reusable (`etc/bindings/profiles/<name>.toml`) configuration layers.
- **Orchestrator** / **Assignment** / **Scope**: optional cluster station allocation (`assign-stations` / `unassign-stations` with fencing generation) and visibility filtering (`ScopeFilter`).

Key Core ADRs in `/home/utabdev/seis-project/crustcomp/docs/adr/`:
- `0001-out-of-process-static-plugins.md`
- `0002-dual-plane-transport-transparent-ipc.md`
- `0003-unified-toml-config-and-live-bindings.md`
- `0004-standalone-core-optional-orchestrator.md`
- `0005-apache2-clean-room-linux-x86_64.md`
- `0006-pluggable-inventory-source-and-rkyv-cache.md`
- `0007-agnostic-core-and-optional-scope-plugin.md`
- `0008-separate-repositories-for-plugins.md`
- `0009-marketplace-plugin-distribution.md`

---

## 4. Open Design Frontier (`S1–S6`)

1. **S1 — Canonical Stream Identity**:
   Map `(FDSN SourceId <-> NET.STA.LOC.CHA)` cleanly across miniSEED v2 and v3 and SeedLink v3.1/v4.0 (`FDSN:NN_SSSSS_LL_B_S_SS` vs legacy fixed-width SEED IDs).
2. **S2 — Protocol Surface**:
   Dual-version SeedLink server:
   - SeedLink `v3.1`: `520`-byte `"SL"` frames (`8`-byte ASCII sequence + `512`-byte miniSEED v2), commands `HELLO`, `STATION`, `SELECT`, `DATA`, `FETCH`, `TIME`, `END`, `INFO` (`ID`, `CAPABILITIES`, `STATIONS`, `STREAMS`, `GAPS`, `CONNECTIONS`, `ALL`).
   - FDSN SeedLink `v4.0`: `17`-byte `"SE"` little-endian binary header + variable payload (miniSEED v2 or v3, JSON, XML), commands `AUTH`, `DATA`, `FETCH`, `STATION`, `SELECT`, `INFO`, `END`, `ERROR`, with optional TLS and token auth.
   - Enforce `ScopeFilter` / visibility rules on served `INFO` and stream subscriptions.
3. **S3 — `crust-mseed` Codec & Differential Oracle**:
   Build a pure-Rust, zero-unsafe (or strictly bounded), Apache-2.0 miniSEED v2 & v3 codec (`crust-mseed` crate inside `seedcrust` workspace). Verify against the local Apache-2.0 **`libmseed 3.1.11`** (`/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed/`) via differential fuzz/oracle testing and `$rust-anything` artifacts where applicable.
4. **S4 — Acquisition Ringbuffer & IPC Data Plane**:
   - Persistent `mmap` disk ringbuffer (`$CRUSTCOMP_ROOT/var/data/seedcrust/`) for sequence-based `DATA`/`FETCH`/`TIME` recovery across restarts without SeisComP's directory explosion.
   - SPMC zero-copy shared-memory egress (`crust_ipc::ShmRingWriter`, `TOPIC_WAVEFORM`) for downstream CrustComP Plugins (`crustarc`, `crust-watcher`, `crust-pick`, etc.).
5. **S5 — Ingestion Driver Interface & Legacy Shim**:
   - Internal async/thread-safe Driver interface (`Driver` trait) for native Rust acquisition backends (`caps`, `serial`, `tcp`, `q330`, `reftek`, `fdsnws`, `pipe`).
   - Optional legacy compatibility shim (`fd 63` pipe framing) if operators need to run existing SeisComP C/Python SeedLink plugins during migration.
6. **S6 — Primary Sources & Interop Verification Gate**:
   - Shallow-clone `SeisComP/seedlink` (`v7` branch) and `SeisComP/extras` (`v7`) purely into a separate test/reference fixture area (or `/tmp`) when running wire-compatibility tests — **do not modify `/home/utabdev/seis-project/seiscomp`**.
   - Gate releases with black-box differential TCP/TLS replay tests against reference `slinktool`, `slarchive`, `SeisComP/seedlink`, and `ObsPy` clients.

---

## 5. Recommended First Steps in This Repository

1. **Bootstrap Repo Structure & Initial Commit:**
   Commit existing `AGENTS.md`, `CLAUDE.md`, `docs/agents/*`, this `HANDOFF.md`, and `docs/research/seedlink-protocol-and-mseed.md` to `seedcrust` (set default branch and create initial `GLOSSARY.md` / `docs/adr/` entries as `S1–S6` decisions lock in).
2. **Scaffold Workspace & SDK Integration:**
   Review `crustcomp plugin new seedcrust` output or initialize a Cargo workspace (`edition = "2024"`, `license = "Apache-2.0"`, path-depending initially on `/home/utabdev/seis-project/crustcomp/crates/crust-{plugin-sdk,ipc,inventory,config}`) with `plugin.toml`, `defaults.toml`, and `PluginRuntime` health/reload/assignment wiring.
3. **Implement & Oracle-Verify `crust-mseed` (`S1` + `S3`):**
   Design canonical `SourceId` + miniSEED v2/v3 parser/writer and build the differential test harness comparing parsed headers/samples/repacking bit-for-bit against `/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed/`.
4. **Implement Ringbuffer (`S4`) & SeedLink v3.1 / v4.0 Server (`S2`):**
   Wire `mmap` persistent ringbuffer + `ShmRingWriter` egress + dual-protocol TCP/TLS listener with `ScopeFilter` enforcement.
5. **Verify Against CrustComP Quality & Supervisor Gates:**
   - `cargo fmt --check`
   - `cargo clippy --all-targets -- -D warnings`
   - `cargo test`
   - `crustcomp plugin pack` -> `crustcomp --root /tmp/crust-verify init` -> `plugin install` -> `enable` -> `start` -> `status --json` -> `reload --json` -> `stop`.
