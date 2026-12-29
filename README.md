<div align="center">

<h1><img src="waveform.svg" alt="SeedCrust" width="100%"></h1>

**Stream seismic waveforms over SeedLink, archive miniSEED, monitor station latency and serve FDSN requests with four Rust plugins for CrustComP.**

[![Latest release](https://img.shields.io/github/v/release/kroniz-utab/seedcrust?style=flat-square&color=72c8ff)](https://github.com/kroniz-utab/seedcrust/releases/latest) ![Platform](https://img.shields.io/badge/Linux-x86__64-334155?style=flat-square)

**[Quick start](#quick-start)** · **[Data sources](#data-sources)** · **[Operations](#operations)** · **[Upgrade](#upgrade)** · **[Development](#development)**

</div>

## Quick start

A station sends a record. **Where does it go?**

| Plugin | Role | Where to look |
|---|---|---|
| `seedcrust` | Receives miniSEED v2/v3 and serves SeedLink v3.1/v4.0 | TCP 18000 or optional TLS 18500 |
| `crustarc` | Writes waveforms to SDS, BUD, DLOG or custom layouts | `var/data/archive` |
| `crust-watcher` | Tracks station latency and stream gaps | [Local summary](http://127.0.0.1:18080/api/v1/summary) |
| `crust-fdsnws` | Serves dataselect, station, event and availability requests | [FDSN service guide](docs/guides/plugins/crust-fdsnws.md) |

On **Linux x86_64**, install [CrustComP](https://github.com/kroniz-utab/crustcomp) and start all four services. The released binaries are static and target CrustComP 0.1.x.

```bash
curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/stable/install.sh | bash
export PATH="$HOME/.local/bin:$PATH"
crustcomp plugin install --bundle full
crustcomp enable seedcrust crustarc crust-watcher crust-fdsnws
crustcomp start
crustcomp status
curl -fsS http://127.0.0.1:18080/healthz
```

For an acquisition node without HTTP data services, use `--bundle acquisition` and omit `crust-fdsnws` from the enable command. The watcher still provides its local monitoring API.

## Data sources

Choose an input in the [SeedCrust configuration](docs/guides/plugins/seedcrust-config.md). A fresh installation has no station data.

- **Upstream SeedLink server** — use the `chain` driver.
- **Files on disk** — use `mseedscan` to read miniSEED.
- **WIN telemetry** — connect [WinCrust](https://github.com/kroniz-utab/wincrust) through `mseedfifo`.

On the same host, `crustarc` reads shared memory and can backfill gaps over SeedLink. The watcher polls local SeedLink by default. On a separate host, install just `crustarc` or `crust-watcher` and configure a remote `slink://` or `slinks://` source.

## Operations

```bash
crustcomp logs seedcrust --lines 50
curl -fsS http://127.0.0.1:18080/api/v1/streams
curl -fsS http://127.0.0.1:18080/api/v1/gaps
```

> **Before exposing a node**, check your firewall and TLS settings. SeedLink listens on all interfaces by default. Remote password authentication requires TLS by default.

<details>
<summary><strong>Ports, archive retention, metrics and configuration overrides</strong></summary>

User configuration overrides live under `$CRUSTCOMP_ROOT/etc/plugins/<name>.toml` (layered over each Plugin's `defaults.toml`, `etc/global.toml`, **Binding Profiles**, and **Station Bindings**). Inspect the resolved configuration for any Plugin with:

```bash
crustcomp config show seedcrust
crustcomp config show crustarc
crustcomp config show crust-watcher
crustcomp config show crust-fdsnws
```

Default ports and endpoints:

- **`seedcrust`**: SeedLink TCP on `0.0.0.0:18000`, opt-in TLS on `0.0.0.0:18500`, shared-memory egress at `seedcrust-waveforms.shm` in the shared-memory directory (`$CRUSTCOMP_SHM_DIR`, else `[ipc] shm_dir` in `etc/global.toml`, else `/dev/shm/crustcomp-<uid>-<hash of the root>/`, else `var/run/`), persistent Ringbuffer in `var/data/seedcrust/ring/`.
- **`crustarc`**: Archives to `var/data/archive` (`layout = "sds"`), persists **State File** at `var/data/crustarc/crustarc.state` (`state_interval = 2000`, `sync_interval_secs = 10`, `idle_flush_secs = 2`). With `retention_days` set (at least 2, 0 = keep everything), expired files are purged once per day at 00:00 UTC, and on startup and reload. The purge is paced to keep the disk usable, so freed space comes back over hours: size the disk for one extra day of data. The former `purge_interval_secs` key is ignored.
- **`crust-watcher`**: HTTP API on `127.0.0.1:18080` exposing `/healthz`, `/api/v1/summary`, `/api/v1/stations`, `/api/v1/stations/{net}_{sta}`, `/api/v1/streams`, `/api/v1/gaps`, and opt-in `/metrics` (`[metrics] prometheus_enabled = true`). Set `[http] bearer_token` or `api_key` to require authentication. The environment variables `CRUST_WATCHER_HTTP_BIND`, `CRUST_WATCHER_BEARER_TOKEN`, `CRUST_WATCHER_API_KEY`, `CRUST_WATCHER_CORS_ALLOWED_ORIGINS` and `CRUST_WATCHER_PROMETHEUS_ENABLED` override the file.
- **`crust-fdsnws`**: HTTP on `127.0.0.1:8080`, opt-in TLS on `127.0.0.1:8443`. See the [configuration reference](docs/guides/plugins/crust-fdsnws-config.md).

</details>

## Upgrade

Read the [changelog](CHANGELOG.md) before moving from a nightly build. Upgrade only installed plugins and plan for a restart.

```bash
crustcomp marketplace update
crustcomp plugin upgrade seedcrust
crustcomp plugin upgrade crustarc
crustcomp plugin upgrade crust-watcher
crustcomp plugin upgrade crust-fdsnws   # if installed
crustcomp stop && crustcomp start   # running Plugins keep the old binary until restarted
```

## Development

The [waveform SDK](https://github.com/kroniz-utab/seedcrust-sdk) handles miniSEED and SeedLink. The [plugin SDK](https://github.com/kroniz-utab/crustcomp-sdk) provides the host interface, authentication and record streams.

Package the Plugins and their catalog into a plain folder, then register that folder. Registering the checkout would clone the Git directory without the built archives.

```bash
./scripts/package-marketplace.sh --output "$HOME/seedcrust-marketplace/marketplace.toml" \
  --dist-dir "$HOME/seedcrust-marketplace/dist"
crustcomp marketplace add seedcrust "$HOME/seedcrust-marketplace"
```

To host the folder on a web server or a release page, add `--archive-base-url <URL of that folder>` so that the catalog holds full archive addresses. CI packs each release this way.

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

## License & Attribution

Licensed under the **Apache License, Version 2.0**. See [LICENSE](./LICENSE), and [NOTICE](./NOTICE) for attribution of the Rust translations of EarthScope `libmseed 3.1.11`, `aws-checksums` CRC-32C, and `y2038` `gmtime64` code.
