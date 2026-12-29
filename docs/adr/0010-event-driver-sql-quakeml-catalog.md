---
status: accepted
---

# `EventDriver` Trait, Pluggable SQL QuakeML 1.2 Catalog, and `fdsnws-event` v1.2

`crust-fdsnws` implements `fdsnws-event` v1.2 behind an internal async `EventDriver` trait (`crust-bus`-ready) backed in `v0.1.2` by `SqlEventDriver` storing indexed event summaries and canonical QuakeML 1.2 payloads over `[events].database_url`.

## Considered Options

- **Defer `fdsnws-event` until `crust-bus` ships in `crustcomp`**: Rejected because Wayfinder `#32` requires all four FDSN v1.x services in `v0.1.2`.
- **Direct read-only coupling to SeisComP's MySQL/PostgreSQL schema**: Rejected because CrustComP nodes do not run SeisComP's legacy C++ database schema or require a central RDBMS.
- **Internal `EventDriver` trait + `SqlEventDriver` with QuakeML 1.2 ingestion (Chosen)**: Delivers compliant `fdsnws-event` v1.2 in `v0.1.2` while preserving a clean swap seam for a future `crust-bus` `EventDriver` (`kroniz-utab/crustcomp#22`).

## Decision Details

- **`EventDriver` Trait & `SqlEventDriver` (`[events].database_url`)**:
  - Async `EventDriver` trait abstracts `query_events`, `list_catalogs`, and `list_contributors` so a future `crust-bus` IPC implementation plugs in without breaking `etc/plugins/crust-fdsnws.toml`.
  - `SqlEventDriver` defaults to `sqlite://var/data/crust-fdsnws/events.db` (SQLite WAL) and supports external `postgres://`, `mysql://`, and `mariadb://` via `sqlx` (`tls-rustls-ring-webpki`).
  - Stores indexed query columns (`public_id`, `catalog`, `contributor`, `event_type`, `origin_time_ns`, `latitude`, `longitude`, `depth_km`, `magnitude`, `mag_type`, `mag_author`, `author`, `region_name`, `updated_ns`, flags for origins/magnitudes/arrivals) alongside the canonical QuakeML 1.2 `<event>` XML subtree.
- **QuakeML 1.2 Ingestion & Deduplication**:
  - Watched drop-directory (`[events].quakeml_dir`, reconciled on startup + `notify` watch + 60s sweep) AND operator CLI command (`crust-fdsnws event import <path>`) parse QuakeML 1.2 (`http://quakeml.org/xmlns/bed/1.2`) via `quick-xml` and idempotently upsert events keyed by `event/@publicID`.
- **`fdsnws-event` v1.2 Query & Output Contract**:
  - Exposes `/fdsnws/event/1/query`, `/catalogs`, `/contributors`, `/version`, and `/application.wadl` (GET + OPTIONS; POST disallowed per FDSN `fdsnws-event` v1.2).
  - Enforces strict `eventid` mutual exclusion against all query filter parameters (including `eventtype`, fixing SeisComP's validation gap).
  - Supports `includeallorigins`, `includeallmagnitudes`, and `includearrivals` (default `false`; ignored on `format=text`), 1-based `offset` (`>= 1`), `limit` (`>= 1`), and `orderby` (`time`, `time-asc`, `magnitude`, `magnitude-asc`).
  - Fixes SeisComP SQL traps: omits `LIMIT` or caps at `i64::MAX` when `offset` is set without `limit` (never `u64::MAX`), orders with nanosecond sub-second precision on the outer query (including radial distance filters), and documents deterministic null-magnitude placement on `orderby=magnitude*`.
  - Outputs QuakeML 1.2 (`application/xml`, default), 14-column `format=text` (`#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType`), and opt-in `format=geojson` (`application/geo+json`). Legacy `sc3ml` and `qml-rt` are omitted.

## Consequences

- `fdsnws-event` ships cleanly inside `v0.1.2` with zero SeisComP RDBMS dependencies and drops directly onto `crust-bus` once upstream contracts finalize.
- SQL query edge cases (`u64::MAX` overflow, radial subquery reordering, `eventid` filter leak) are eliminated.
