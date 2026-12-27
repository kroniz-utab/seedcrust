---
status: accepted
---

# Marketplace Workspace Layout, `crust-recordstream`, SDK Wiring, and Implementation Waves

The `kroniz-utab/seedcrust` repository is structured as a single Cargo workspace publishing three independently installable CrustComP Plugins (`seedcrust`, `crustarc`, `crust-watcher`) plus three reusable pure-Rust library crates (`crust-mseed`, `crust-slink-proto`, `crust-recordstream`) and the `acquisition` Bundle.

## Considered Options

- **Embed `tokio` inside `crustcomp` core SDK**: Rejected because CrustComP Plugins are out-of-process static OS binaries (CrustComP ADR-0001) that do not share an in-process async runtime with `crustcompd`. Keeping `crustcomp` core synchronous and zero-`tokio` keeps the Supervisor minimal and lets CPU-bound or CLI Plugins avoid async runtime overhead.
- **Duplicate `shm://` and SeedLink client ingestion inside `crustarc` and `crust-watcher`**: Rejected because both Plugins—and all future remote processing Plugins installed on processing-only nodes without a local `seedcrust`—require the same transport-transparent `RecordStream` abstraction (`shm://`, `slink://`, `slinks://`, `auto`) and shared `TOPIC_WAVEFORM` envelope format.
- **Require `seedcrust` in `crustarc`/`crust-watcher` `plugin.toml` `dependencies`**: Rejected because CrustComP's pre-install compatibility gate blocks installation unless every declared dependency is installed locally, which would prevent standalone remote archiving/monitoring against third-party or remote SeedLink servers.
- **Multi-crate Marketplace workspace with `crust-recordstream`, per-plugin `tokio`, and `dependencies = []` (Chosen)**: Preserves decoupled installation, lets processing-only servers pull waveforms remotely from acquisition nodes without installing `seedcrust`, and shares one verified `RecordStream` implementation across all waveform consumers.

## Decision Details

- **Workspace Layout (Edition `2024`, `Apache-2.0`, Linux `x86_64`)**:
  - `Cargo.toml` — Workspace manifest enforcing `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]`.
  - `NOTICE` — Apache-2.0 attribution for EarthScope `libmseed 3.1.11` translated algorithms.
  - `marketplace.toml` — Multi-plugin catalog named `"seedcrust"` defining `[bundles] acquisition = ["seedcrust", "crustarc", "crust-watcher"]`.
  - `crust-mseed` — Pure synchronous `#![forbid(unsafe_code)]` miniSEED v2/v3 codec, `SourceId`, and `NsTime` (zero `tokio`).
  - `crust-slink-proto` — Pure `#![forbid(unsafe_code)]` SeedLink v3.1 & FDSN v4.0 wire protocol codec and state machines.
  - `crust-recordstream` — Reusable async `RecordStream` client (`shm://`, `slink://`, `slinks://`, `auto`) + shared `TOPIC_WAVEFORM` `WaveformEnvelope` framing + automatic SeedLink backfill on `ReadOutcome::OverrunGap`.
  - *Superseded (#172):* these library crates no longer live in this repository. `crust-mseed` and `crust-slink-proto` come from `kroniz-utab/seedcrust-sdk`; `crust-recordstream`, `crust-auth`, and `crust-logging` come from `kroniz-utab/crustcomp-sdk`. All resolve from crates.io. Fix a crate in its SDK repository and release it first, then raise its version here. The C oracles stay in `rust/oracles/` and test the published crates.
  - `plugins/seedcrust/`, `plugins/crustarc/`, `plugins/crust-watcher/` — Independently installable Plugin binary crates, each co-located with `plugin.toml` and `defaults.toml`.
  - `rust/` — `$rust-anything` tracking artifacts (`MAP.md`, `DECISIONS.md`) and thin C oracle wrappers (`oracles/`).
  - `docs/` — Architecture plan (`PLAN.md`), ADRs (`adr/`), agent guidelines (`agents/`), and primary-source research (`research/`).
- **CrustComP SDK Wiring & Runtime Stack**:
  - Wire `crust-plugin-sdk`, `crust-ipc`, `crust-inventory`, and `crust-config` via relative path dependencies (`../crustcomp/crates/...`) during active `development`, switching to pinned git/tag refs before `nightly`/`stable` releases. *Superseded:* they now resolve from crates.io at the versions in the root `Cargo.toml`.
  - Standardize the `seedcrust` async Plugins and `crust-recordstream` on `tokio` (`rt-multi-thread`, `net`, `io-util`, `sync`, `time`, `signal`), `rustls` / `tokio-rustls`, and `axum` (for `crust-watcher`).
  - Host `crust_plugin_sdk::PluginRuntime::run()` on a dedicated OS thread per Plugin binary, forwarding `on_reload`, `on_assign_stations`, `on_unassign_stations`, `on_scope_filter`, and `on_shutdown` hooks into the Tokio runtime via channels.
- **Manifest Capabilities & Distributed Topology**:
  - All three Plugins declare `dependencies = []`, `crustcomp_api = "^0.1.0"`, `ipc_proto = "1.0"`, `os = "linux"`, `arch = "x86_64"`.
  - `seedcrust` declares `provides = ["seedlink-server", "waveform-shm"]`; `crustarc` and `crust-watcher` declare `consumes = ["waveform-shm", "seedlink-server"]` as optional runtime capabilities.
  - Processing-only nodes install only processing Plugins (never requiring local `seedcrust`) and pull waveforms from remote acquisition nodes over `slink://` or `slinks://` using `crust-recordstream`.
- **Six-Wave `$rust-anything` Roadmap**:
  - `S1` (Workspace Bootstrap & `crust-mseed`) -> `S2` (`crust-slink-proto` & `crust-recordstream`) -> `{S3 (seedcrust), S4 (crustarc), S5 (crust-watcher)}` -> `S6` (Marketplace Packaging, Supervisor E2E & Benchmarks).

## Consequences

- `seedcrust`, `crustarc`, and `crust-watcher` can be installed individually or together via `crustcomp plugin install --bundle acquisition@seedcrust`.
- Waves `S3`, `S4`, and `S5` share stable library boundaries (`crust-mseed`, `crust-slink-proto`, `crust-recordstream`) and can be implemented in parallel once `S2` completes.
- Future processing Plugins in separate repositories can depend on `crust-recordstream` and `crust-mseed` to operate seamlessly across both co-located (`shm://`) and remote processing-only (`slinks://`) deployments.
