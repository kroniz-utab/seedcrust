---
status: proposed
---

# Span Snapshot With Bounded Staleness, Opt-In for Multi-Writer Backends

`crust-fdsnws` serves `fdsnws-availability` (`/query*`, `/extent*`, `ext/availability/1/*`) and `fdsnws-station` availability joins (`includeavailability`, `matchtimeseries`) from an in-memory **Span Snapshot** instead of querying `spans` per request. This amends ADR-0008's "external writers are immediately visible" guarantee: the snapshot refreshes at startup, on reload, and after local watcher writes and watch recovery. A flush that only extends existing spans publishes the committed extensions in memory. Writes that add or remove spans refresh from SQL. A periodic refresh picks up writes from other processes (`crust-fdsnws index sync`, other nodes on a shared PostgreSQL/MySQL index). This refresh is scheduled at `[index].sweep_interval_secs` (default `60s`) and remains scheduled at `60s` when `0` disables periodic reconciliation. Visibility depends on the completion of ongoing work, SQL commits, and snapshot publication. The snapshot is enabled by default on SQLite. On PostgreSQL and MySQL/MariaDB it is off unless `[index].span_cache_external_backends = true`, so the default for multi-writer deployments keeps ADR-0008's live-read guarantee.

## Considered Options

- **SeisComP `DataAvailabilityCache` model (lazy `300s` TTL, all backends, `/query` segments still read live)**: Rejected. It refreshes on the request thread and serves `/extent` from cache while `/query` reads live, so the two endpoints can disagree for up to the TTL (see `docs/research/2026-12-03-seiscomp-fdsnws-station-concurrency-and-availability-caching.md`).
- **SQLite-only, never cache multi-writer backends**: Rejected as too rigid; single-writer PostgreSQL/MySQL deployments gain the same throughput and accept the bounded staleness explicitly.
- **Opt-in per backend class with scheduled and post-flush refresh (Chosen)**.

## Consequences

- All availability routes and station joins read from one snapshot, so `/query` and `/extent` always agree with each other.
- `fdsnws-dataselect` keeps reading `spans` and `sections` from SQL so that a single request sees one consistent index state.
- When `spans` exceeds `[index].span_cache_max_rows` (default `250_000`, `0` disables), the snapshot is dropped (logging a `WARN` once per drop condition) and requests fall back to SQL.
