---
status: accepted
---

# `crust-watcher` JSON-Only Monitoring API and Ingestion Contract

`crust-watcher` replaces SeisComP `slmon` / `slmon2` with a pull-based, versioned HTTP JSON API designed for external monitoring systems, dropping static HTML dashboard generation in favor of structured JSON endpoints and opt-in Prometheus metrics.

## Considered Options

- **Drop-in static HTML generator (`slmon` parity)**: Rejected because external monitoring stacks (Grafana, Prometheus, Zabbix, custom NOC dashboards) consume structured APIs rather than scraped static HTML; static HTML and interactive SPAs are explicitly out of scope.
- **Always-on Prometheus `/metrics` or push webhooks/WebSockets**: Rejected as defaults to keep the v0.1 attack surface and config minimal; Prometheus exposition is available as an opt-in config toggle, and push transports are deferred.
- **Versioned JSON API + opt-in Prometheus `/metrics` (Chosen)**: Keeps `crust-watcher` lightweight, composable with any monitoring stack, and aligned with CrustComP's `MmapInventory` and `ScopeFilter` contracts.

## Decision Details

- **Dual Ingestion**: Universal native SeedLink v3.1/v4.0 client via `crust-slink-proto` (`INFO STATIONS`/`INFO STREAMS`/`INFO GAPS` polling + optional live header streaming, compatible with `seedcrust` and third-party/legacy SeedLink servers), plus an optional local zero-copy `shm://` + UDS control-socket fast path when co-located with `seedcrust`.
- **Targeting & Persistence**: Supports multi-target `[[targets]]` configuration and optional per-target station filters, while **defaulting to fetching state for all stations** exposed by the upstream server (matching `slmon`). Persists latest `last_data` / `last_feed` snapshots atomically to `$CRUSTCOMP_ROOT/var/data/crust-watcher/state.json` across restarts.
- **HTTP Surface (default bind `127.0.0.1:18080`, HTTPS delegated to reverse proxy in v0.1)**:
  - `GET /healthz`
  - `GET /api/v1/summary`
  - `GET /api/v1/stations` (filterable by `net`, `sta`, `tag`, `status`, `group`; enriched with coordinates from CrustComP `MmapInventory`; filtered by `ScopeFilter` / `AssignStations`)
  - `GET /api/v1/stations/{net}_{sta}` (underscore separator matching SeisComP and CrustComP `NET_STA` conventions)
  - `GET /api/v1/streams`
  - `GET /api/v1/gaps`
  - `GET /metrics` (Prometheus/OpenMetrics text exposition — **disabled by default**, enabled via explicit config flag `metrics.prometheus_enabled = true`)
- **Latency & Rollup Semantics**: Preserves `data_latency_secs`, `feed_latency_secs`, and `diff_latency_secs`, channel-band priority (`HH > BH > SH > EH > LH > other`), worst-channel `Station Rollup`, and configurable per-band severity thresholds (`ok` / `warn` / `critical` / `offline` + optional `slmon_tier` 0–11).
- **Optional Auth & CORS**: Optional `Authorization: Bearer <token>`, optional `X-API-Key` (`API_KEY`) header auth, and optional CORS allowlist — all disabled by default when bound to localhost and configurable via `defaults.toml` / env vars.

## Consequences

- External monitoring systems get stable JSON schemas and CrustComP inventory coordinates without requiring an external FDSNWS HTTP service.
- Station lookup URLs strictly use `{net}_{sta}` (underscore) rather than `{net}.{sta}`.
- Operators requiring Prometheus scraping must explicitly enable it in plugin configuration.

## Amendment 2026-12-28: one severity scale

The optional 0 to 11 tier named under "Latency & Rollup Semantics" is removed, with its JSON fields, metric and status filter values. `ok` / `warn` / `critical` / `offline` from the configurable limits is the only scale. The default limits are now 300 / 3600 / 86400 seconds, and 3600 / 21600 / 172800 for `LH`, whose records can take many minutes to fill.
