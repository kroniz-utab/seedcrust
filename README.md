# SeedCrust

SeedCrust is an Apache-2.0, pure-Rust multi-plugin [CrustComP](https://github.com/kroniz-utab/crustcomp) **Marketplace** for Linux `x86_64` providing real-time seismic waveform acquisition, archiving, latency monitoring, and FDSN web services across legacy **SeedLink v3.1** / **miniSEED v2** and modern **FDSN SeedLink v4.0** / **miniSEED v3**.

## Overview

SeedCrust replaces the SeisComP SeedLink acquisition suite (`seedlink`, `slarchive` and station latency monitoring) and `fdsnws` with four out-of-process static Plugins managed by the `crustcompd` Supervisor and backed by shared pure-Rust protocol and waveform crates:

### Marketplace Plugins

| Plugin | Version | Provides | Consumes | Role |
| :--- | :---: | :--- | :--- | :--- |
| `seedcrust` | `0.1.0` | `seedlink-server`, `waveform-shm` | — | Persistent segmented **Ringbuffer** (`ring/`), lock-free `shm://` waveform egress, dual-version SeedLink v3.1 / FDSN v4.0 TCP (`18000`) & opt-in TLS (`18500`) server with `AUTH USERPASS \| JWT`, native **Drivers** (`chain`, `mseedscan`, `mseedfifo`), and opt-in `fd 63` **Legacy Shim** (`legacy_pipe`). |
| `crustarc` | `0.1.0` | — | `waveform-shm`, `seedlink-server` | Waveform archiver (`SDS`, `BUD`, `DLOG`, and custom **Archive Layouts**) with `-Fi`/`-Fc` **Overlap Filters**, `RLIMIT_NOFILE` idle-FD eviction, two-phase dirty-FD syncing, atomic `#V2`/legacy **State Files**, and automatic SeedLink backfill on shared-memory `OverrunGap` (plus `slarchive`-compatible standalone CLI mode). |
| `crust-watcher` | `0.1.0` | — | `waveform-shm`, `seedlink-server` | Real-time stream latency monitor computing **Data Latency**, **Feed Latency**, and **Diff Latency** with channel-band priority (`HH > BH > SH > EH > LH > other`), worst-channel **Station Rollup**, `ok`/`warn`/`critical`/`offline` severity from configurable per-band limits (defaults 5 min / 1 h / 1 day; `LH` 1 h / 6 h / 2 days), `MmapInventory` coordinate enrichment, `axum` HTTP JSON API (`127.0.0.1:18080`), and opt-in Prometheus `/metrics`. |
| `crust-fdsnws` | `0.1.0` | `fdsnws` | `waveform-shm`, `seedlink-server` | FDSN web services (`dataselect`, `station`, `event`, `availability`) over HTTP (`127.0.0.1:8080`) and opt-in TLS (`127.0.0.1:8443`), with an SQL availability index (SQLite, PostgreSQL or MySQL). See the [guide](docs/guides/plugins/crust-fdsnws.md). |

### SDK Crates

The shared crates come from crates.io. Their source, tests, and fixes live in [`crustcomp-sdk`](https://github.com/kroniz-utab/crustcomp-sdk) (`crust-recordstream`, `crust-auth`, `crust-logging`, and the CrustComP Plugin SDK) and [`seedcrust-sdk`](https://github.com/kroniz-utab/seedcrust-sdk) (`crust-mseed`, `crust-slink-proto`).

- `crust-mseed` (`#![forbid(unsafe_code)]`) — Synchronous miniSEED v2/v3 parser and encoder, canonical `SourceId`, and leap-second-aware `NsTime`.
- `crust-slink-proto` (`#![forbid(unsafe_code)]`) — SeedLink v3.1 and FDSN v4.0 wire protocol codec and session state machines.
- `crust-recordstream` (`#![forbid(unsafe_code)]`) — Transport-transparent async **RecordStream** client (`shm://`, `slink://`, `slinks://`, `auto`) with automatic SeedLink backfill on `OverrunGap` and atomic **State File** persistence.
- `crust-auth` (`#![forbid(unsafe_code)]`) — Shared authentication: SHA-256 userpass, HTTP Digest, JWT/JWKS, and the EIDA token bridge.
- `crust-logging` (`#![forbid(unsafe_code)]`) — Shared `tracing_subscriber` initialization on `stderr` (structured JSON in daemon mode, compact human-readable in CLI mode).

### Deployment Topologies

- **Co-Located Acquisition Node:** Runs `seedcrust`, `crustarc`, and `crust-watcher` under `crustcompd`. By default `crustarc` (`source = "auto"`) reads the local `shm://` ring, waits for the node's own `seedcrust` when it is still starting (see the [configuration reference](docs/guides/plugins/seedcrust-config.md)), and falls back to local SeedLink `FETCH`/`DATA` backfill if a ring overrun occurs. `crust-watcher` polls SeedLink on `127.0.0.1:18000` by default; set a target's `endpoint = "auto"` to read the ring.
- **Processing-Only Node:** Every Plugin declares `dependencies = []`, so downstream nodes can install only `crustarc` and/or `crust-watcher` without `seedcrust` and pull waveforms remotely over `slink://` or `slinks://`.

---

## Installation

> **Platform requirement:** Linux `x86_64`, CrustComP 0.1.0 or newer in the 0.1 series. The released Plugin binaries are static.

### 1. Install CrustComP

```bash
curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/stable/install.sh | bash
# Custom root:
# curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/stable/install.sh | bash -s -- --root /opt/crustcomp
```

The installer puts `crustcomp` in `~/.local/bin` and initializes `~/.crustcomp`. If `~/.local/bin` was newly added to your `PATH`, reload your shell profile or run `export PATH="$HOME/.local/bin:$PATH"`.

### 2. Install Plugins

`crustcomp init` registers the [official Plugin catalog](https://github.com/kroniz-utab/crustcomp-plugins). The `acquisition` **Bundle** is `seedcrust`, `crustarc` and `crust-watcher`; `webservices` is `crust-fdsnws` (see its [guide](docs/guides/plugins/crust-fdsnws.md)); `full` is all four.

```bash
crustcomp plugin install --bundle acquisition
crustcomp plugin install crust-fdsnws   # web services, if wanted
crustcomp plugin list
```

Or install only what the node needs:

```bash
crustcomp plugin install seedcrust
# Processing-only node: archive and monitor a remote server
crustcomp plugin install crustarc
crustcomp plugin install crust-watcher
```

Alternatively, without the official catalog, use this repository's releases: `crustcomp marketplace add seedcrust https://github.com/kroniz-utab/seedcrust/releases/latest/download`.

### 3. Enable and Start

```bash
crustcomp enable seedcrust crustarc crust-watcher
crustcomp start
crustcomp status
```

Logs, live reload and stop:

```bash
crustcomp logs seedcrust --lines 50
crustcomp reload
crustcomp stop
```

### 4. Upgrade

```bash
crustcomp marketplace update
crustcomp plugin upgrade seedcrust
crustcomp plugin upgrade crustarc
crustcomp plugin upgrade crust-watcher
crustcomp plugin upgrade crust-fdsnws   # if installed
crustcomp stop && crustcomp start   # running Plugins keep the old binary until restarted
```

Coming from a `0.1.x` nightly: see the [changelog](CHANGELOG.md).

### Build from source (developers)

Package the Plugins and their catalog into a plain folder, then register that folder. Do not register the checkout itself: `crustcomp` clones a Git directory, and the clone has no built archives.

```bash
./scripts/package-marketplace.sh --output "$HOME/seedcrust-marketplace/marketplace.toml" \
  --dist-dir "$HOME/seedcrust-marketplace/dist"
crustcomp marketplace add seedcrust "$HOME/seedcrust-marketplace"
```

To host the folder on a web server or a release page, add `--archive-base-url <URL of that folder>` so that the catalog holds full archive addresses; CI packs each release this way.

Binaries from a native build need a glibc at least as new as the build machine's. For static (musl) binaries, build in Docker and pack them with the target and the Rust copyright file of that build:

```bash
docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo -v "$PWD":/src -w /src \
  rust:1-alpine sh -ec 'cargo build --release --locked --target x86_64-unknown-linux-musl \
      -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
    cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" target/x86_64-unknown-linux-musl/release/'
./scripts/package-marketplace.sh --skip-build --target x86_64-unknown-linux-musl \
  --output "$HOME/seedcrust-marketplace/marketplace.toml" --dist-dir "$HOME/seedcrust-marketplace/dist" \
  --rust-copyright target/x86_64-unknown-linux-musl/release/COPYRIGHT-library.html
```

---

## Configuration & Endpoints

User configuration overrides live under `$CRUSTCOMP_ROOT/etc/plugins/<name>.toml` (layered over each Plugin's `defaults.toml`, `etc/global.toml`, **Binding Profiles**, and **Station Bindings**). Inspect the resolved configuration for any Plugin with:

```bash
crustcomp config show seedcrust
crustcomp config show crustarc
crustcomp config show crust-watcher
crustcomp config show crust-fdsnws
```

Default ports and endpoints:

- **`seedcrust`**: SeedLink TCP on `0.0.0.0:18000`, opt-in TLS on `0.0.0.0:18500`, shared-memory egress at `seedcrust-waveforms.shm` in the shared-memory directory (`$CRUSTCOMP_SHM_DIR`, else `[ipc] shm_dir` in `etc/global.toml`, else `/dev/shm/crustcomp-<uid>-<hash of the root>/`, else `var/run/`), persistent Ringbuffer in `var/data/seedcrust/ring/`.
- **`crustarc`**: Archives to `var/data/archive` (`layout = "sds"`), persists **State File** at `var/data/crustarc/crustarc.state` (`state_interval = 2000`, `sync_interval_secs = 10`, `idle_flush_secs = 2`). With `retention_days` set (at least 2; 0 = keep everything), expired files are purged once per day at 00:00 UTC, and on startup and reload. The purge is paced to keep the disk usable, so freed space comes back over hours: size the disk for one extra day of data. The former `purge_interval_secs` key is ignored.
- **`crust-watcher`**: HTTP API on `127.0.0.1:18080` exposing `/healthz`, `/api/v1/summary`, `/api/v1/stations`, `/api/v1/stations/{net}_{sta}`, `/api/v1/streams`, `/api/v1/gaps`, and opt-in `/metrics` (`[metrics] prometheus_enabled = true`). Set `[http] bearer_token` or `api_key` to require authentication; the environment variables `CRUST_WATCHER_HTTP_BIND`, `CRUST_WATCHER_BEARER_TOKEN`, `CRUST_WATCHER_API_KEY`, `CRUST_WATCHER_CORS_ALLOWED_ORIGINS` and `CRUST_WATCHER_PROMETHEUS_ENABLED` override the file.
- **`crust-fdsnws`**: HTTP on `127.0.0.1:8080`, opt-in TLS on `127.0.0.1:8443`. See the [configuration reference](docs/guides/plugins/crust-fdsnws-config.md).

---

## License & Attribution

Licensed under the **Apache License, Version 2.0**. See [LICENSE](./LICENSE), and [NOTICE](./NOTICE) for attribution of the Rust translations of EarthScope `libmseed 3.1.11`, `aws-checksums` CRC-32C, and `y2038` `gmtime64` code.
