# SeedCrust

SeedCrust is an Apache-2.0, pure-Rust multi-plugin [CrustComP](https://github.com/kroniz-utab/crustcomp) **Marketplace** for Linux `x86_64` providing real-time seismic waveform acquisition, archiving, and latency monitoring across legacy **SeedLink v3.1** / **miniSEED v2** and modern **FDSN SeedLink v4.0** / **miniSEED v3**.

## Overview

SeedCrust replaces the SeisComP SeedLink acquisition suite (`seedlink`, `slarchive` and station latency monitoring) with three out-of-process static Plugins managed by the `crustcompd` Supervisor and backed by shared pure-Rust protocol and waveform crates:

### Marketplace Plugins (`acquisition` Bundle)

| Plugin | Version | Provides | Consumes | Role |
| :--- | :---: | :--- | :--- | :--- |
| `seedcrust` | `0.1.0` | `seedlink-server`, `waveform-shm` | — | Persistent segmented **Ringbuffer** (`ring/`), lock-free `shm://` waveform egress, dual-version SeedLink v3.1 / FDSN v4.0 TCP (`18000`) & opt-in TLS (`18500`) server with `AUTH USERPASS \| JWT`, native **Drivers** (`chain`, `mseedscan`, `mseedfifo`), and opt-in `fd 63` **Legacy Shim** (`legacy_pipe`). |
| `crustarc` | `0.1.0` | — | `waveform-shm`, `seedlink-server` | Waveform archiver (`SDS`, `BUD`, `DLOG`, and custom **Archive Layouts**) with `-Fi`/`-Fc` **Overlap Filters**, `RLIMIT_NOFILE` idle-FD eviction, two-phase dirty-FD syncing, atomic `#V2`/legacy **State Files**, and automatic SeedLink backfill on shared-memory `OverrunGap` (plus `slarchive`-compatible standalone CLI mode). |
| `crust-watcher` | `0.1.0` | — | `waveform-shm`, `seedlink-server` | Real-time stream latency monitor computing **Data Latency**, **Feed Latency**, and **Diff Latency** with channel-band priority (`HH > BH > SH > EH > LH > other`), worst-channel **Station Rollup**, `ok`/`warn`/`critical`/`offline` severity from configurable per-band limits (defaults 5 min / 1 h / 1 day; `LH` 1 h / 6 h / 2 days), `MmapInventory` coordinate enrichment, `axum` HTTP JSON API (`127.0.0.1:18080`), and opt-in Prometheus `/metrics`. |

### SDK Crates

The shared crates come from crates.io. Their source, tests, and fixes live in [`crustcomp-sdk`](https://github.com/kroniz-utab/crustcomp-sdk) (`crust-recordstream`, `crust-auth`, `crust-logging`) and [`seedcrust-sdk`](https://github.com/kroniz-utab/seedcrust-sdk) (`crust-mseed`, `crust-slink-proto`).

- `crust-mseed` (`#![forbid(unsafe_code)]`) — Synchronous miniSEED v2/v3 parser and encoder, canonical `SourceId`, and leap-second-aware `NsTime`.
- `crust-slink-proto` (`#![forbid(unsafe_code)]`) — SeedLink v3.1 and FDSN v4.0 wire protocol codec and session state machines.
- `crust-recordstream` (`#![forbid(unsafe_code)]`) — Transport-transparent async **RecordStream** client (`shm://`, `slink://`, `slinks://`, `auto`) with automatic SeedLink backfill on `OverrunGap` and atomic **State File** persistence.
- `crust-auth` (`#![forbid(unsafe_code)]`) — Shared authentication: SHA-256 userpass, HTTP Digest, JWT/JWKS, and the EIDA token bridge.
- `crust-logging` (`#![forbid(unsafe_code)]`) — Shared `tracing_subscriber` initialization on `stderr` (structured JSON in daemon mode, compact human-readable in CLI mode).

### Deployment Topologies

- **Co-Located Acquisition Node:** Runs `seedcrust`, `crustarc`, and `crust-watcher` under `crustcompd`. `crustarc` and `crust-watcher` attach to local `shm://` (`$CRUSTCOMP_ROOT/var/run/seedcrust-waveforms.shm`) by default (`source = "auto"`; `endpoint = "auto"` for a `crust-watcher` target), wait for the node's own `seedcrust` when it is still starting (see the [configuration reference](docs/guides/plugins/seedcrust-config.md)), and fall back to local SeedLink `FETCH`/`DATA` backfill if a ring overrun occurs.
- **Processing-Only Node:** Every Plugin declares `dependencies = []`, so downstream nodes can install only `crustarc` and/or `crust-watcher` without `seedcrust` and pull waveforms remotely over `slink://` or `slinks://`.

---

## Installation (Public Installer)

> **Platform requirement:** Linux `x86_64` (`crustcomp_api = "^0.1.0"`, `ipc_proto = "1.0"`).

### 1. Install CrustComP

Install the `crustcomp` CLI and `crustcompd` Supervisor using the public installer (which also initializes `$CRUSTCOMP_ROOT` at `~/.crustcomp` by default):

```bash
curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/development/install.sh | bash
```

To install from the `stable` release branch or customize `$CRUSTCOMP_ROOT`:

```bash
curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/development/install.sh | bash -s -- --branch stable
# Custom root example:
# curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/development/install.sh | bash -s -- --root /opt/crustcomp
```

If `~/.local/bin` was newly added to your `PATH`, reload your shell profile or run `export PATH="$HOME/.local/bin:$PATH"`.

### 2. Register the SeedCrust Marketplace

There is no published release yet, so the release URLs below do not work; build from a source checkout instead.

Register the published SeedCrust Marketplace from GitHub Releases (where `marketplace.toml` and the `.tar.zst` Plugin archives are hosted together):

```bash
crustcomp marketplace add seedcrust https://github.com/kroniz-utab/seedcrust/releases/latest/download
# Or pin a specific release tag:
# crustcomp marketplace add seedcrust https://github.com/kroniz-utab/seedcrust/releases/download/v0.1.0
crustcomp plugin search
```

For local development builds from a source checkout, package the Plugins and their catalog into a plain folder, then register that folder. Do not register the checkout itself: `crustcomp` clones a Git directory, and the clone has no built archives.

```bash
./scripts/package-marketplace.sh --output "$HOME/seedcrust-marketplace/marketplace.toml" \
  --dist-dir "$HOME/seedcrust-marketplace/dist"
crustcomp marketplace add seedcrust "$HOME/seedcrust-marketplace"
```

Binaries from a native build need a glibc at least as new as the build machine's. For older servers, build static (musl) binaries in Docker and pack them with the target and the Rust copyright file of that build:

```bash
docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo -v "$PWD":/src -w /src \
  rust:1-alpine sh -ec 'cargo build --release --locked --target x86_64-unknown-linux-musl \
      -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
    cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" target/x86_64-unknown-linux-musl/release/'
./scripts/package-marketplace.sh --skip-build --target x86_64-unknown-linux-musl \
  --output "$HOME/seedcrust-marketplace/marketplace.toml" --dist-dir "$HOME/seedcrust-marketplace/dist" \
  --rust-copyright target/x86_64-unknown-linux-musl/release/COPYRIGHT-library.html
```

> Release catalogs uploaded to GitHub Releases are generated with `./scripts/package-marketplace.sh --archive-base-url https://github.com/kroniz-utab/seedcrust/releases/download/<tag>` so `marketplace.toml` references reachable flat release asset URLs instead of gitignored `dist/*.tar.zst` paths.

### 3. Install Plugins

Install the full `acquisition` **Bundle** (`seedcrust`, `crustarc`, and `crust-watcher`):

```bash
crustcomp plugin install --bundle acquisition@seedcrust
```

Or install individual Plugins for your node role:

```bash
# Acquisition node
crustcomp plugin install seedcrust@seedcrust

# Processing-only node (remote archiving / monitoring without local seedcrust)
crustcomp plugin install crustarc@seedcrust
crustcomp plugin install crust-watcher@seedcrust
```

Verify installed Plugins and versions:

```bash
crustcomp plugin list
```

### 4. Enable and Start

Enable the installed Plugins and start `crustcompd`:

```bash
crustcomp enable seedcrust crustarc crust-watcher
crustcomp start
crustcomp status
```

To inspect logs, live-reload configuration, or stop services:

```bash
crustcomp logs seedcrust --lines 50
crustcomp reload
crustcomp stop
```

### 5. Upgrade Installed Plugins

Refresh the cached Marketplace catalog and upgrade any installed Plugin while preserving your overrides in `$CRUSTCOMP_ROOT/etc/plugins/<name>.toml`:

```bash
crustcomp marketplace update seedcrust
crustcomp plugin upgrade seedcrust@seedcrust
crustcomp plugin upgrade crustarc@seedcrust
crustcomp plugin upgrade crust-watcher@seedcrust
crustcomp stop && crustcomp start   # running Plugins keep the old binary until restarted
```

---

## Configuration & Endpoints

User configuration overrides live under `$CRUSTCOMP_ROOT/etc/plugins/<name>.toml` (layered over each Plugin's `defaults.toml`, `etc/global.toml`, **Binding Profiles**, and **Station Bindings**). Inspect the resolved configuration for any Plugin with:

```bash
crustcomp config show seedcrust
crustcomp config show crustarc
crustcomp config show crust-watcher
```

Default ports and endpoints:

- **`seedcrust`**: SeedLink TCP on `0.0.0.0:18000`, opt-in TLS on `0.0.0.0:18500`, shared-memory egress at `var/run/seedcrust-waveforms.shm`, persistent Ringbuffer in `var/data/seedcrust/ring/`.
- **`crustarc`**: Archives to `var/data/archive` (`layout = "sds"`), persists **State File** at `var/data/crustarc/crustarc.state` (`state_interval = 2000`, `sync_interval_secs = 10`, `idle_flush_secs = 2`). With `retention_days` set (at least 2; 0 = keep everything), expired files are purged once per day at 00:00 UTC, and on startup and reload. The purge is paced to keep the disk usable, so freed space comes back over hours: size the disk for one extra day of data. The former `purge_interval_secs` key is ignored.
- **`crust-watcher`**: HTTP API on `127.0.0.1:18080` exposing `/healthz`, `/api/v1/summary`, `/api/v1/stations`, `/api/v1/stations/{net}_{sta}`, `/api/v1/streams`, `/api/v1/gaps`, and opt-in `/metrics` (`[metrics] prometheus_enabled = true`).

---

## License & Attribution

Licensed under the **Apache License, Version 2.0**. See [LICENSE](./LICENSE), and [NOTICE](./NOTICE) for attribution of the Rust translations of EarthScope `libmseed 3.1.11`, `aws-checksums` CRC-32C, and `y2038` `gmtime64` code.
