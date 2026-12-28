# `crust-fdsnws` Configuration Reference (`etc/plugins/crust-fdsnws.toml`)

User configuration overrides for `crust-fdsnws` live at `$CRUSTCOMP_ROOT/etc/plugins/crust-fdsnws.toml` (Layer 3 of CrustComP's 6-layer TOML config resolution, layered over `plugins/crust-fdsnws/defaults.toml` and `etc/global.toml`, and optionally overridden at startup via `--set KEY=VALUE`).

All fields below are verified directly from `plugins/crust-fdsnws/src/config.rs`, the `crust-auth` crate, `plugins/crust-fdsnws/defaults.toml`, `plugins/crust-fdsnws/src/runtime.rs`, and the `crust-logging` crate.

> **Important Deserialization Behavior (`serde`):**
> - Every config struct (`FdsnwsConfig`, `HttpConfig`, `TlsConfig`, `ServicesConfig`, `ArchiveConfig`, `IndexConfig`, `RealtimeConfig`, `InventoryConfig`, `EventsConfig`, `AuthConfig`, `UserPassEntry`, `LimitsConfig`, `MetricsConfig`, `LoggingConfig`) uses `#[serde(default)]` **without** `#[serde(deny_unknown_fields)]` so global `[node]`, `[cluster]`, and `[ipc]` tables in `etc/global.toml` pass through cleanly.
> - **Misspelled or unknown keys are silently ignored** and inherit defaults. Always inspect resolved config with `crustcomp config show crust-fdsnws` after edits.
> - Defining `[[archives]]` or `[[auth.users]]` in `crust-fdsnws.toml` **replaces** the corresponding array from `defaults.toml`.

> **Supported SQL backends:** SQLite, PostgreSQL, MySQL. Other databases (MariaDB included) are not recommended and are not verified.

---

## 1. `[logging]`

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `logging.level` | `string` | `"trace"`, `"debug"`, `"info"`, `"warn"`, `"error"`, `"off"` (case-insensitive) or `EnvFilter` directive (`=`, `,`, `[`) | `"info"` | `"info"` | **Optional** | No (Restart) | Parsed once at daemon startup by `crust-logging`. Overridden by valid `RUST_LOG`. Invalid strings silently fall back to `"info"`. |

---

## 2. `[http]` — Plaintext Listener, Proxy Headers, CORS & Compression

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `http.enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | No (Restart) | Enables plaintext HTTP/1.1+h2c listener. Validation fails if both `http.enabled` and `tls.enabled` are `false`. |
| `http.bind` | `string` | Valid `"IP:port"` socket address | `"127.0.0.1:8080"` | `"127.0.0.1:8080"` | **Optional** | No (Restart) | Validated via `SocketAddr::from_str` when `http.enabled = true`. Bound once at startup. |
| `http.public_base_url` | `string` | `""` or `http://...` / `https://...` URL without whitespace | `""` | `""` | **Optional** | Yes | Highest-precedence external base URL (trailing slash stripped) for WADL, OpenAPI, error bodies, and UI. Errors if non-empty without `http://`/`https://` scheme, host, or if containing whitespace. |
| `http.trust_proxy_headers` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Honors `X-Forwarded-Proto` (`http`/`https`) and `X-Forwarded-Host` when `public_base_url` is empty **and** peer IP matches `trusted_proxies`. |
| `http.trusted_proxies` | `array<string>` | Bare IPv4/IPv6 or CIDR (`"a.b.c.d/N"`, `"fd00::/M"`) | `["127.0.0.1/32", "::1/128"]` | `["127.0.0.1/32", "::1/128"]` | **Optional** | Yes | IPv4 CIDRs also match IPv4-mapped IPv6 (`::ffff:a.b.c.d`). Invalid IP/CIDR or out-of-range prefix fails validation. |
| `http.cors_allowed_origins` | `array<string>` | `[]`, `["*"]`, or exact origin URLs | `[]` | `[]` | **Optional** | Yes | Empty disables CORS response headers. Non-matching `OPTIONS` preflights return FDSN `403`. |
| `http.compression_enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Enables dynamic `gzip` / `zstd` response compression on eligible responses (never compresses `204` or `304`). |

---

## 3. `[tls]` — Independent HTTPS / HTTP/2 Listener (`rustls` + `ring`)

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `tls.enabled` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | No (Restart) | Enables independent TLS listener. Can run alongside or instead of `[http]`. |
| `tls.bind` | `string` | Valid `"IP:port"` socket address | `"127.0.0.1:8443"` | `"127.0.0.1:8443"` | **Optional** | No (Restart) | Validated as `SocketAddr` when `tls.enabled = true`. Bound once at startup. |
| `tls.cert_path` | `string` | Path to PEM certificate chain | `""` | `""` | **Conditionally Mandatory** *(required when `tls.enabled = true`)* | No (Restart) | Relative paths resolve from CWD (prefer absolute paths). Startup fails if empty, unreadable, or contains 0 valid certs when enabled. |
| `tls.key_path` | `string` | Path to PEM private key (PKCS#8, PKCS#1, SEC1) | `""` | `""` | **Conditionally Mandatory** *(required when `tls.enabled = true`)* | No (Restart) | Startup fails if empty, unreadable, or mismatched with `cert_path`. |
| `tls.http2` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | No (Restart) | Advertises ALPN `["h2", "http/1.1"]` when `true`, or `["http/1.1"]` when `false`. |

---

## 4. `[services]` — Endpoint Toggles, Defaults & Metadata Attribution

*Note: Disabling an already-running service via `crustcomp reload` takes effect immediately on HTTP handlers, **but enabling a service that was `false` at startup requires restarting `crust-fdsnws`** because background SQL/cache tasks only spawn at startup when enabled.*

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `services.dataselect` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Partial* | Enables `/fdsnws/dataselect/1/*` and spawns `HotWaveformCache` task at startup. |
| `services.station` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Partial* | Enables `/fdsnws/station/1/*` and loads/watches `StationCache` at startup. |
| `services.event` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Partial* | Enables `/fdsnws/event/1/*` and spawns `SqlEventDriver` + QuakeML ingester at startup. |
| `services.availability` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Partial* | Enables `/fdsnws/availability/1/*` and `station` availability queries (`includeavailability`/`matchtimeseries`). |
| `services.ext_availability_alias` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Exposes SeisComP compatibility alias `/fdsnws/ext/availability/1/*` when `services.availability = true`. |
| `services.allow_miniseed3` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Opt-in support for `format=miniseed3`/`mseed3` and `Accept: application/vnd.fdsn.mseed3` on `dataselect`. Reflected in WADL/OpenAPI. |
| `services.event_geojson` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Opt-in support for `format=geojson` (`application/geo+json`) on `fdsnws-event`. Reflected in WADL/OpenAPI. |
| `services.station_includerestricted_default` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Default value for `includerestricted` on `fdsnws-station` when omitted from query/POST. Reflected accurately in `station` WADL. |
| `services.availability_includerestricted_default` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Default value for `includerestricted` on `fdsnws-availability` when omitted. Reflected accurately in `availability` WADL. |
| `services.agency_id` | `string` | Arbitrary identifier string | `"CrustComP"` | `"CrustComP"` | **Optional** | Yes | Emitted as `<Sender>` in StationXML 1.2 and sanitized into `smi:<authority>/EventParameters` + `<creationInfo><agencyID>` in QuakeML 1.2. |
| `services.source` | `string` | Arbitrary source string | `"SeedCrust"` | `"SeedCrust"` | **Optional** | Yes | Emitted as `<Source>` in StationXML 1.2, `<creationInfo><author>` in QuakeML 1.2, and GeoJSON `metadata.title`. |

---

## 5. `[[archives]]` — Indexed Cold Waveform Archive Roots

`defaults.toml` configures one archive entry matching `crustarc`'s default `SDS` directory (`var/data/archive`). Relative `path` values resolve under `$CRUSTCOMP_ROOT`.

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `archives[].name` | `string` | Identifier string | `"default"` | `"default"` | **Optional** | Yes* | Logical root label used as tie-breaker if multiple archive paths hash to the same FNV-1a 63-bit `root_id`. |
| `archives[].layout` | `string` | `"sds"`, `"bud"`, `"dlog"`, `"custom"` (case-insensitive) | `"sds"` | `"sds"` | **Optional** | Yes* | Validated against allowed layout names; unknown values fail validation. Scanner recursively indexes valid miniSEED files beneath `path`. |
| `archives[].path` | `string` | Non-empty filesystem path | `"var/data/archive"` | `"var/data/archive"` | **Optional** | Yes* | Relative paths resolve against `$CRUSTCOMP_ROOT`. Empty/whitespace path fails validation. |
| `archives[].template` | `string` | Path template string | `""` | `""` | **Conditionally Mandatory** *(must be non-empty when `layout = "custom"`)* | Yes* | Enforced non-empty by validation whenever `layout = "custom"`. |

*\*Applied live via `on_reload` and triggers archive reconciliation if `availability` / `dataselect` / `station` spawned the index task at startup.*

---

## 6. `[index]` — Pluggable SQL `AvailabilityIndexDriver`

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `index.database_url` | `string` | `sqlite://...`, `sqlite::memory:`, `postgres://...`, `postgresql://...`, `mysql://...`, `mariadb://...` | `"sqlite://var/data/crust-fdsnws/availability.db"` | `"sqlite://var/data/crust-fdsnws/availability.db"` | **Optional** | No (Restart) | Relative SQLite file paths resolve under `$CRUSTCOMP_ROOT`; parent directories auto-created. Connected once at startup (zero C DB libs). |
| `index.subindex_secs` | `integer` (`u64`) | `>= 1` | `3600` | `3600` | **Optional** | Yes | Sparse `timeindex_blob` checkpoint interval in seconds per file section (`0` fails validation). |
| `index.sweep_interval_secs` | `integer` (`u64`) | `>= 0` (`0` disables periodic sweep) | `60` | `60` | **Optional** | Yes | Interval, measured from the previous start, for fallback reconciliation, SQLite `PASSIVE` WAL checkpoints, and periodic **Span Snapshot** refresh. With `0`, only the periodic snapshot refresh is scheduled, at `60s`. |
| `index.watch_enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Enables debounced recursive `notify` filesystem watching over `[[archives]]`. |
| `index.read_pool_size` | `integer` (`u32`) | `>= 1` | `8` | `8` | **Optional** | No (Restart) | Max SQL connections in read pool (`0` fails validation). Applied once at SQL pool creation. |
| `index.span_cache_max_rows` | `integer` (`usize`) | `>= 0` (`0` disables) | `250000` | `250000` | **Optional** | Yes | Maximum `spans` rows held in the in-memory **Span Snapshot** (`ArcSwap`). If `spans` exceeds this cap (or a SEED code exceeds inline capacity), the snapshot is cleared (`WARN`) and reads fall back to SQL. Reloading `0` clears immediately. |
| `index.span_cache_external_backends` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Opt-in **Span Snapshot** caching for PostgreSQL and MySQL/MariaDB (`sqlite` is cached whenever `span_cache_max_rows > 0`). The periodic refresh picks up external writes. Leave `false` to preserve ADR-0008 live multi-writer reads. |
| `index.watch_debounce_ms` | `integer` (`u64`) | `>= 1` | `2000` | `2000` | **Optional** | Yes | Quiet period after a filesystem event before the watcher flushes the changed paths. Removals and renames have their flush dispatched within 200 ms (or this value, if smaller) of the first one, or as soon as an in-progress scan, checkpoint and Span Snapshot refresh finish. |
| `index.watch_flush_max_ms` | `integer` (`u64`) | `1`..=`30000` | `30000` | `30000` | **Optional** | Yes | Debounce dispatch cap measured from the first pending event, including during continuous ingest. Query-visible lag also includes ongoing indexer work, commits, and Span Snapshot publication; the maximum leaves 30 s of the 60 s lag budget for them. Keep it at or below half the ring's retention (roadmap rule 5). |
| `index.watch_queue_capacity` | `integer` (`usize`) | `1..=tokio::sync::Semaphore::MAX_PERMITS` | `8192` | `8192` | **Optional** | Yes | Capacity of the watcher queue and the pending-path set. Queue overflow triggers fresh watch registration and reconciliation. |
| `index.batch_max_files` | `integer` (`usize`) | `>= 1` | `512` | `512` | **Optional** | Yes | Maximum planned file writes per SQLite commit in watcher flushes and archive scans, including offline `index sync`. Prune and directory-prefix deletes each run as one statement and are not split. |
| `index.batch_max_sections_and_spans` | `integer` (`usize`) | `>= 0` (`0` disables the row cap) | `16384` | `16384` | **Optional** | Yes | Maximum planned `sections` plus `spans` rows per SQLite commit in watcher flushes and archive scans, including offline `index sync`. Counts every nested span, append tail-gap spans, and in-place section or span extensions; a delete plans no rows and uses only a `batch_max_files` slot. Pending writes commit before a new plan would exceed either cap, and a file over the row cap is committed by itself. |
| `index.scan_pause_ms` | `integer` (`u64`) | `>= 0` (`0` disables) | `50` | `50` | **Optional** | Yes | Pause between commits of startup, reload, and offline `index sync` scans. |
| `index.wal_autocheckpoint_pages` | `integer` (`u32`) | `1..=2147483647` | `10000` | `10000` | **Optional** | No (Restart) | SQLite `wal_autocheckpoint`. Ignored by PostgreSQL and MySQL. |

---

## 7. `[realtime]` — `Hot-Cold Stitching` & `RecordStream`

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `realtime.enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Enables hot-tail stitching on `dataselect` (both on-demand `TIME` queries and background `HotWaveformCache`). |
| `realtime.source` | `string` | `"auto"`, `"shm"`, `"slink"`, `"slinks"`, `"seedlink"` (case-insensitive) | `"auto"` | `"auto"` | **Optional** | Yes | Transport for continuous `HotWaveformCache` (`hot_cache_secs > 0`). On-demand mode (`hot_cache_secs = 0`) always uses `seedlink_url` `TIME`. |
| `realtime.shm_path` | `string` | Filesystem path (absolute or `$CRUSTCOMP_ROOT`-relative) | `"var/run/seedcrust-waveforms.shm"` | `"var/run/seedcrust-waveforms.shm"` | **Optional** | Yes | Used when `hot_cache_secs > 0` and `source` is `"auto"` or `"shm"`. Unlike `crustarc`/`seedcrust`, relative values resolve against `$CRUSTCOMP_ROOT`, not `/dev/shm` `tmpfs` (set explicit `/dev/shm/...` path if `seedcrust` places SHM there). |
| `realtime.seedlink_url` | `string` | `"slink://host[:port]"`, `"slinks://host[:port]"`, or `[host][:port]` | `"slink://127.0.0.1:18000"` | `"slink://127.0.0.1:18000"` | **Optional** | Yes | SeedLink v3.1/v4.0 upstream URI for on-demand `TIME`, `"slink"` mode, and SHM `OverrunGap` backfill. Rejects `shm://`. |
| `realtime.realtime_gap_secs` | `integer` (`u64`) | `>= 0` (`0` = no embargo) | `0` | `0` | **Optional** | Yes | Suppresses waveform data newer than `now - realtime_gap_secs` across `dataselect` selections. |
| `realtime.hot_cache_secs` | `integer` (`u64`) | `>= 0` (`0` = on-demand SeedLink `TIME`) | `0` | `0` | **Optional** | Yes | `> 0` starts background `RecordStream` consumer holding up to `hot_cache_secs` (and max `256 MiB`) in RAM; `0` clears/stops cache. |
| `realtime.io_timeout_secs` | `integer` (`u64`) | `>= 1` (`0` clamped to `1`) | `15` | `15` | **Optional** | Yes | Connect, probe, and read timeout in seconds for upstream SeedLink `RecordStream` calls. A hot-tail query that times out makes dataselect answer `503` with `Retry-After` (`[limits].retry_after_secs`) instead of a partial `200`; hot data above `dataselect_max_bytes` answers `413`. |
| `realtime.tls_ca_file` | `string` | `""` or PEM root CA file path | `""` | `""` | **Optional** | Yes | Custom CA bundle for `slinks://` connections (relative to CWD; falls back to `LIBSLINK_CA_CERT_*` or system CAs when empty). |
| `realtime.tls_server_name` | `string` | `""` or DNS hostname / IP string | `""` | `""` | **Optional** | Yes | Overrides SNI / certificate hostname verification on `slinks://` connections when non-empty. |

---

## 8. `[inventory]` — Two-Tier `rkyv` `StationCache`

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `inventory.inventory_dir` | `string` | Directory path (absolute or `$CRUSTCOMP_ROOT`-relative) | `"etc/inventory"` | `"etc/inventory"` | **Optional** | Yes* | Directory of StationXML 1.x, SC3ML, and Dataless SEED files (`<= 256 MiB` each). |
| `inventory.cache_path` | `string` | File path (absolute or `$CRUSTCOMP_ROOT`-relative) | `"var/cache/crust-fdsnws/station-cache.rkyv"` | `"var/cache/crust-fdsnws/station-cache.rkyv"` | **Optional** | Yes* | Atomic two-tier `rkyv` cache file (`<= 512 MiB`). Parent directories auto-created. |
| `inventory.coordinate_precision` | `integer` (`u8`) | `0..=255` (`0` = unrounded; clamped at `12` decimal places) | `0` | `0` | **Optional** | Yes | Decimal rounding applied to station/channel latitude and longitude in StationXML / text outputs (`0` preserves exact stored float). |
| `inventory.watch_enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes* | Enables debounced `notify` watches on `inventory_dir` (`200 ms` debounce, `1000 ms` max coalesce). |
| `inventory.conditional_requests` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Enables HTTP `If-None-Match` (`ETag`) and `If-Modified-Since` (`Last-Modified`) -> `304 Not Modified` handling on `station` GET/HEAD. |

*\*Reloaded live and rebuilds `StationCache` when `services.station` was `true` at startup.*

---

## 9. `[events]` — `SqlEventDriver` & QuakeML 1.2 Ingestion

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `events.database_url` | `string` | `sqlite://...`, `sqlite::memory:`, `postgres://...`, `postgresql://...`, `mysql://...`, `mariadb://...` | `"sqlite://var/data/crust-fdsnws/events.db"` | `"sqlite://var/data/crust-fdsnws/events.db"` | **Optional** | No (Restart) | Relative `sqlite://...` paths resolve under `$CRUSTCOMP_ROOT`. Connected once at startup and by `crust-fdsnws event import`. |
| `events.quakeml_dir` | `string` | Directory path (absolute or `$CRUSTCOMP_ROOT`-relative) | `"var/data/crust-fdsnws/quakeml"` | `"var/data/crust-fdsnws/quakeml"` | **Optional** | No (Restart) | Watched directory for `.xml` QuakeML 1.2 drops; path is captured once at startup. |
| `events.sweep_interval_secs` | `integer` (`u64`) | `>= 0` (`0` disables periodic timer; `notify` still runs if enabled) | `60` | `60` | **Optional** | Partial* | Periodic directory rescan interval in seconds for `quakeml_dir`. Re-read after each sweep or `notify` event; changing `0 -> >0` requires a restart (or a `quakeml_dir` filesystem event) because `0` disables the timer branch. |
| `events.watch_enabled` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | No (Restart) | Enables `notify` watch on `quakeml_dir` at startup. |
| `events.hide_comments` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Strips `<comment>` elements from QuakeML 1.2 query responses when `true`. |
| `events.hide_station_magnitudes` | `bool` | `true` \| `false` | `true` | `true` | **Optional** | Yes | Strips `<stationMagnitude>` and `<stationMagnitudeContribution>` elements from QuakeML 1.2 responses when `true`. |
| `events.default_catalog` | `string` | Default catalog name or `""` | `""` | `""` | **Optional** | Yes | Assigned at ingest time when a QuakeML `<event>` has no explicit catalog. |
| `events.default_contributor` | `string` | Default contributor name or `""` | `""` | `""` | **Optional** | Yes | Assigned at ingest time when a QuakeML `<event>` lacks `creationInfo/agencyID`. |

*\*Re-read after each sweep or `notify` event (when `services.event = true` at startup); changing `0 -> >0` requires a restart or a `quakeml_dir` filesystem event because `0` disables the timer branch.*

---

## 10. `[auth]` & `[[auth.users]]` — Shared Authentication (`crust-auth`)

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `auth.users` / `[[auth.users]]` | `array<table>` | Array of user objects (`username`, `password_hash`, `allow_stations`) | `[]` | `[]` | **Optional** | Yes | Static HTTP Digest users (and shared SHA-256 user list). Replaces `defaults.toml` list when defined. |
| `auth.users[].username` | `string` | Non-empty string | *(n/a)* | `""` | **Mandatory** *(per entry)* | Yes | Empty username fails `Authenticator::from_config`. |
| `auth.users[].password_hash` | `string` | `"digest_sha256:<realm>:<64-hex>"`, `"digest_md5:<realm>:<32-hex>"` *(also parses `sha256$...`/`sha256:...`)* | *(n/a)* | `""` | **Mandatory** *(per entry)* | Yes | **For HTTP Digest (`/queryauth`, `/extentauth`), use `digest_sha256:` or `digest_md5:`**. Plain `sha256$...` hashes do not verify HTTP Digest challenges. |
| `auth.users[].allow_stations` | `array<string>` | Station globs (`"IU.*"`, `"XX.PRIV1"`, `"XX_*"`) | *(n/a)* | `[]` | **Optional** | Yes | Empty `[]` allows all restricted stations (still subject to `Scope`). Public `OPEN` stations always stay readable regardless of `allow_stations`. |
| `auth.restricted_stations` | `array<string>` | Globs matching `NET.STA` or `NET_STA` | `[]` | `[]` | **Optional** | Yes | Marks stations as restricted across `dataselect`, `station`, and `availability` (anonymous access gets `403` on `dataselect`, hidden when `includerestricted = false`). |
| `auth.htdigest_path` | `string` | `""` or path to Apache `htdigest` file | `""` | `""` | **Optional** | Yes | Relative to CWD (prefer absolute paths). Reads `username:realm:ha1` lines (`32` hex = MD5, `64` hex = SHA-256, optional `md5:`/`sha256:` prefix); `#` comments skipped; grants `allow_stations = []`. |
| `auth.digest_realm` | `string` | Non-empty realm string (`""` falls back to `"fdsnws"`) | `"fdsnws"` | `"fdsnws"` | **Optional** | Yes | Must match `<realm>` inside static `digest_*:<realm>:...` and `htdigest` entries. |
| `auth.digest_nonce_secret` | `string` | `""`, `"hex:<hex>"`, or raw UTF-8 secret | `""` | `""` | **Optional** | Yes | Signs stateless Digest nonces. If empty, derives from `eida_hmac_secret` when enabled, else generates a fresh random ephemeral key on every startup/reload (invalidating prior nonces with `stale=true`). |
| `auth.digest_nonce_ttl_secs` | `integer` (`u64`) | `>= 1` (`0` clamped to `1`) | `300` | `300` | **Optional** | Yes | Stateless HTTP Digest nonce validity window in seconds. |
| `auth.digest_algorithm` | `string` | `"SHA-256"` (`"sha-256"`, `"SHA256"`, `"sha256"`) or `"MD5"` (`"md5"`) | `"SHA-256"` | `"SHA-256"` | **Optional** | Yes | Default RFC 7616 algorithm advertised in `WWW-Authenticate: Digest` challenges. |
| `auth.jwt_hs256_secret` | `string` | `""` or shared UTF-8 secret | `""` | `""` | **Optional** | Yes | Enables static `HS256` Bearer JWT verification when non-empty after trim. |
| `auth.jwt_eddsa_public_key_pem` | `string` | Inline X.509 SPKI PEM (`-----BEGIN PUBLIC KEY-----`) | `""` | `""` | **Optional** | Yes | Enables `EdDSA` (Ed25519) JWT verification; takes precedence over `jwt_eddsa_public_key_path`. |
| `auth.jwt_eddsa_public_key_path` | `string` | Path to Ed25519 SPKI PEM file | `""` | `""` | **Optional** | Yes | Read from CWD/absolute path when inline PEM is empty; errors if missing or non-Ed25519. |
| `auth.jwt_rs256_public_key_pem` | `string` | Inline SPKI or PKCS#1 RSA PEM (`2048..=8192` bits) | `""` | `""` | **Optional** | Yes | Enables `RS256` JWT verification; takes precedence over `jwt_rs256_public_key_path`. |
| `auth.jwt_rs256_public_key_path` | `string` | Path to RSA PEM public key file | `""` | `""` | **Optional** | Yes | Read from CWD/absolute path when inline PEM is empty; errors if missing or invalid. |
| `auth.jwt_issuer` | `string` | `""` or exact expected JWT `iss` claim | `""` | `""` | **Optional** | Yes | Enforces exact `iss` match when non-empty after trim. Tokens verified by a JWKS key must carry `iss` even when this is empty. |
| `auth.jwt_audience` | `string` | `""` or exact expected JWT `aud` claim | `""` | `""` | **Optional** *(mandatory with `jwt_jwks_urls` or `jwt_oidc_issuers`)* | Yes | Requires JWT `aud` string or array to include this value when non-empty after trim. Empty together with a remote key source fails startup and reload. |
| `auth.jwt_jwks_urls` | `array<string>` | Direct JWKS URLs (`https://` only; anything else fails startup and reload) | `[]` | `[]` | **Optional** | Yes | Polled asynchronously by the background JWKS refresher (`10s` HTTP timeout, preserving prior keys on transient errors; symmetric `oct` keys are ignored and non-`https` redirects are refused). |
| `auth.jwt_oidc_issuers` | `array<string>` | OIDC issuer base URLs (`https://` only; anything else fails startup and reload) | `[]` | `[]` | **Optional** | Yes | Queries `<issuer>/.well-known/openid-configuration` to discover `jwks_uri`. |
| `auth.jwt_jwks_update_min_secs` | `integer` (`u64`) | `<= jwt_jwks_update_max_secs` (refresher sleeps `.max(10)`) | `300` | `300` | **Optional** | Yes | Minimum interval between JWKS refresh attempts (`> jwt_jwks_update_max_secs` fails validation). |
| `auth.jwt_jwks_update_max_secs` | `integer` (`u64`) | `>= jwt_jwks_update_min_secs` | `86400` | `86400` | **Optional** | Yes | Maximum age in seconds before cached JWKS keys are considered stale. |
| `auth.eida_auth_enabled` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Enables stateless HMAC **EIDA Auth Bridge** (`POST /fdsnws/dataselect/1/auth`). Requires `eida_hmac_secret` or `eida_hmac_secret_env`. |
| `auth.eida_hmac_secret` | `string` | `""`, `"hex:<hex>"`, or raw UTF-8 secret | `""` | `""` | **Conditionally Mandatory** *(when `eida_auth_enabled = true` and `eida_hmac_secret_env` unset)* | Yes | Inline secret overrides `eida_hmac_secret_env` when non-empty. |
| `auth.eida_hmac_secret_env` | `string` | Environment variable name holding `"hex:<hex>"` or UTF-8 secret | `""` | `""` | **Conditionally Mandatory** *(when `eida_auth_enabled = true` and `eida_hmac_secret` empty)* | Yes | Fails startup/reload if named env var is missing or empty while `eida_auth_enabled = true`. |
| `auth.eida_token_ttl_secs` | `integer` (`u64`) | `>= 1` | `86400` | `86400` | **Optional** | Yes | Validity TTL in seconds for minted EIDA HTTP Digest credentials (`0` fails validation when EIDA bridge enabled). |

---

## 11. `[limits]` — Request Bounds, Streaming Chunks & Backpressure

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `limits.max_uri_bytes` | `integer` (`usize`) | `1..=2000` | `2000` | `2000` | **Optional** | Yes | Raw request URI ceiling (`414 Request-URI Too Large`). Values `0` or `> 2000` fail validation per FDSN Commonalities v1.2. |
| `limits.max_post_body_bytes` | `integer` (`usize`) | `>= 1` | `2097152` (`2 MiB`) | `2097152` | **Optional** | Yes | Max `POST` body size in bytes across `dataselect`, `station`, `availability`, and `/auth` (`413`). |
| `limits.dataselect_max_post_lines` | `integer` (`usize`) | `>= 1` | `10000` | `10000` | **Optional** | Yes | Max stream selection lines accepted in a single POST body across `dataselect`, `station`, and `availability` (`413`). |
| `limits.dataselect_max_bytes` | `integer` (`u64`) | `>= 1` | `536870912` (`512 MiB`) | `536870912` | **Optional** | Yes | Maximum estimated/emitted waveform bytes per `dataselect` response (`413`). |
| `limits.dataselect_stream_chunk_bytes` | `integer` (`usize`) | `>= 512` | `65536` (`64 KiB`) | `65536` | **Optional** | Yes | Stream buffer flush chunk size in bytes for `dataselect` (`< 512` fails validation). |
| `limits.max_concurrent_dataselect` | `integer` (`usize`) | `>= 1` | `32` | `32` | **Optional** | Yes | Concurrent `dataselect` stream semaphore permits (`503` + `Retry-After` when saturated). Changing value allocates a new semaphore. |
| `limits.max_concurrent_station` | `integer` (`usize`) | `>= 1` | `8` | `8` | **Optional** | Yes | Concurrent `station` streaming (`>= 64 KiB`) semaphore permits (`503` + `Retry-After` when saturated; `< 64 KiB` buffered responses bypass it). Changing value allocates a new semaphore. |
| `limits.retry_after_secs` | `integer` (`u64`) | `>= 0` (emits `.max(1)` in HTTP header) | `5` | `5` | **Optional** | Yes | `Retry-After` seconds header returned alongside HTTP `503` on dataselect or station concurrency saturation. |
| `limits.station_max_objects` | `integer` (`usize`) | `>= 0` (`0` = unlimited) | `1000000` | `1000000` | **Optional** | Yes | Max matched station/channel objects in `fdsnws-station` before `413 Payload Too Large`. |
| `limits.event_max_results` | `integer` (`usize`) | `>= 0` (`0` = unlimited) | `100000` | `100000` | **Optional** | Yes | Max events returned (or requested via `limit`) on `fdsnws-event` before `413 Payload Too Large`. |

---

## 12. `[metrics]` — Opt-In Prometheus Exposition

| Key | Type | Valid Values | `defaults.toml` | Rust `Default` | Status | Reload Live? | Description & Validation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `metrics.prometheus_enabled` | `bool` | `true` \| `false` | `false` | `false` | **Optional** | Yes | Enables `GET /metrics` (`404` FDSN error when `false`) and advertises `/metrics` in `/openapi.json`. |

---

## 13. Environment Variable Overrides

| Environment Variable | Applies To | Behavior |
| :--- | :--- | :--- |
| `CRUSTCOMP_ROOT` | Root directory | Overridden by `--root <PATH>`; defaults to an existing `$HOME/.crustcomp`, then an existing `/var/lib/crustcomp`, else `$HOME/.crustcomp`. |
| `CRUSTCOMP_PLUGIN_NAME` | Plugin identity | Non-empty trimmed string overrides default `"crust-fdsnws"`. |
| `RUST_LOG` | `[logging].level` | Standard `tracing_subscriber::EnvFilter` override for `stderr` JSON logs (startup only). |
| Custom variable named by `auth.eida_hmac_secret_env` | EIDA HMAC secret | Read when `eida_auth_enabled = true` and `eida_hmac_secret` is empty (`hex:<hex>` or UTF-8). Live-reloaded. |
| `LIBMSEED_LEAPSECOND_FILE` | `crust-mseed` | Optional IERS/NTP leap-second table path (silent fallback to embedded table). |
| `LIBSLINK_CA_CERT_FILE` / `LIBSLINK_CA_CERT_PATH` | `crust-recordstream` | Fallback root CA file/dir for `slinks://` when `[realtime].tls_ca_file` is empty. |

---

## 14. Critical Config Caveats & Traps

1. **Silent Unknown Keys:** Always run `crustcomp config show crust-fdsnws` after editing TOML files—misspelled keys (for instance `http.bind_addr` instead of `http.bind`, or `services.miniseed3` instead of `services.allow_miniseed3`) deserialize cleanly without error and keep default values.
2. **`$CRUSTCOMP_ROOT`-Relative vs. CWD-Relative Paths:**
   - Resolved under **`$CRUSTCOMP_ROOT`**: `[[archives]].path`, `[index].database_url` (relative `sqlite://...`), `[realtime].shm_path`, `[inventory].inventory_dir`, `[inventory].cache_path`, `[events].database_url` (relative `sqlite://...`), `[events].quakeml_dir`.
   - Passed directly as OS paths (use **absolute paths**!): `[tls].cert_path`, `[tls].key_path`, `[realtime].tls_ca_file`, `[auth].htdigest_path`, `[auth].jwt_eddsa_public_key_path`, `[auth].jwt_rs256_public_key_path`.
3. **`[realtime].shm_path` Does Not Auto-Resolve `/dev/shm`:** `defaults.toml` sets `shm_path = "var/run/seedcrust-waveforms.shm"`, whereas `seedcrust` defaults to `/dev/shm/crustcomp-<uid>-<hash>/seedcrust-waveforms.shm`. In `source = "auto"`, `crust-fdsnws` seamlessly falls back to `[realtime].seedlink_url` (`slink://127.0.0.1:18000`) when that `var/run/` path does not exist; set `shm_path` to the explicit `/dev/shm/...` path if you want `hot_cache_secs > 0` to attach directly to `shm://`.
4. **Digest `HA1` vs. SHA-256 Entries:** `[auth].users` parses `sha256$<salt>$<hex>` entries from shared `seedcrust` configs without erroring, **but** RFC 7616 HTTP Digest verification on `/queryauth` and `/extentauth` requires precomputed `digest_sha256:<realm>:<64-hex>`, `digest_md5:<realm>:<32-hex>`, an `[auth].htdigest_path` file, or Bearer JWTs / EIDA `/auth` credentials.
5. **Ephemeral `digest_nonce_secret`:** Leaving both `[auth].digest_nonce_secret` and `eida_auth_enabled` unset generates a random ephemeral HMAC key in RAM at startup and on every `crustcomp reload`, issuing one `stale=true` challenge retry to active Digest clients across reloads or behind load balancers. Set a shared `digest_nonce_secret` (or `eida_hmac_secret`) for multi-instance or zero-retry deployments.
6. **Restart Required to Enable Disabled Services or Swap DB URLs:** Turning `[services].station`, `event`, `dataselect`, or `availability` from `false` -> `true`, or changing `[http].bind`, `[tls].*`, `[index].database_url`, `[events].database_url`, `[events].quakeml_dir`, or `[events].watch_enabled`, requires restarting `crust-fdsnws`.
7. **`fdsnws-availability` Covers Indexed Disk Archives Only:** `/fdsnws/availability/1/*` queries SQL `spans` scanned from `[[archives]]` on disk; transient packets only sitting in the `seedcrust` Ringbuffer are not included until archived to disk by `crustarc` (`v0.1.0` disk-only coverage deliberately diverges from [ADR-0008](../../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md)'s live hot-tail availability wording).
8. **`limits.dataselect_max_post_lines` Shared Across All POST Services:** Despite its name, `dataselect_max_post_lines` limits line counts on `POST` bodies for `dataselect`, `station`, and `availability` alike.
9. **`includerestricted` Defaults to `false`:** Both `[services].station_includerestricted_default` and `availability_includerestricted_default` default to `false` (strictly matching FDSN specs, unlike SeisComP's runtime inverse behavior).
10. **`Scope` `tag:` Rule Limitation (`v0.1.0`):** `crustcomp plugin set-scope` filters `net:<NET>` and `station:<NET.STA>` rules immediately, but `tag:<tag>` rules do not match stations inside `crust-fdsnws` in `v0.1.0`.

---

## 15. SeisComP `fdsnws.cfg` to `crust-fdsnws.toml` Key Mapping

| SeisComP `fdsnws.cfg` Key | `crust-fdsnws.toml` Key & Notes |
| :--- | :--- |
| `listenAddress` / `port` | `[http].bind` (`"IP:port"`, e.g. `"0.0.0.0:8080"`) |
| `useSSL` / `listenAddressSSL` / `portSSL` / `sslCertificate` / `sslPrivateKey` | `[tls].enabled`, `tls.bind`, `tls.cert_path`, `tls.key_path` (`http2 = true`) |
| `connections` | `[limits].max_concurrent_dataselect` / `max_concurrent_station` (active concurrency semaphores + `503 Retry-After`) |
| `agencyID` | `[services].agency_id` |
| `serveDataSelect` / `serveStation` / `serveEvent` / `serveAvailability` | `[services].{dataselect,station,event,availability}` |
| `allowRestricted` | `[services].{station,availability}_includerestricted_default` + `[auth].restricted_stations` |
| `dataAvailability.enable` / `enableConditionalRequests` | `[services].availability`, `[inventory].conditional_requests` |
| `inventoryCoordinatePrecision` | `[inventory].coordinate_precision` |
| `recordBulkSize` / `samplesM` | `[limits].dataselect_stream_chunk_bytes` / `[limits].dataselect_max_bytes` (byte cap) |
| `queryObjects` / `eventMaxResults` (SQL limit) | `[limits].station_max_objects` / `[limits].event_max_results` |
| `recordSource` / `sdsarchive` / `fastsds://` | `[[archives]]` + `[index].database_url` (SQL byte-range index) + `[realtime].*` |
| `htpasswd` / `auth.enable` / `auth.secretKeyFile` / `auth.tokenTTL` | `[auth].users` / `[auth].htdigest_path`, `[auth].eida_auth_enabled`, `eida_hmac_secret*`, `eida_token_ttl_secs` |
| `jwt.enable` / `jwt.issuers` / `jwt.updateMinSeconds` / `jwt.updateMaxSeconds` | `[auth].jwt_{oidc_issuers,jwks_urls,hs256_secret,eddsa_*,rs256_*,jwks_update_*}` |
| `hideComments` / `hideStationMagnitudes` | `[events].hide_comments`, `[events].hide_station_magnitudes` |
| `realtimeGap` | `[realtime].realtime_gap_secs` |
| `corsOrigin` | `[http].cors_allowed_origins` |

---

## 16. Complete Annotated Example (`etc/plugins/crust-fdsnws.toml`)

```toml
[logging]
level = "info"

[http]
enabled = true
bind = "127.0.0.1:8080"
public_base_url = "https://fdsn.example.org"
trust_proxy_headers = false
trusted_proxies = ["127.0.0.1/32", "::1/128"]
cors_allowed_origins = ["*"]
compression_enabled = true

[tls]
enabled = false
bind = "127.0.0.1:8443"
cert_path = ""
key_path = ""
http2 = true

[services]
dataselect = true
station = true
event = true
availability = true
ext_availability_alias = true
allow_miniseed3 = true
event_geojson = true
station_includerestricted_default = false
availability_includerestricted_default = false
agency_id = "SeedCrust"
source = "RegionalSeismicCenter"

[[archives]]
name = "default"
layout = "sds"
path = "var/data/archive"
template = ""

[index]
database_url = "sqlite://var/data/crust-fdsnws/availability.db"
subindex_secs = 3600
sweep_interval_secs = 60
watch_enabled = true
read_pool_size = 8

[realtime]
enabled = true
source = "auto"
shm_path = "var/run/seedcrust-waveforms.shm"
seedlink_url = "slink://127.0.0.1:18000"
realtime_gap_secs = 0
hot_cache_secs = 3600
io_timeout_secs = 15
tls_ca_file = ""
tls_server_name = ""

[inventory]
inventory_dir = "etc/inventory"
cache_path = "var/cache/crust-fdsnws/station-cache.rkyv"
coordinate_precision = 0
watch_enabled = true
conditional_requests = true

[events]
database_url = "sqlite://var/data/crust-fdsnws/events.db"
quakeml_dir = "var/data/crust-fdsnws/quakeml"
sweep_interval_secs = 60
watch_enabled = true
hide_comments = false
hide_station_magnitudes = true
default_catalog = "RSC"
default_contributor = "RSC"

[auth]
restricted_stations = ["XX.*"]
htdigest_path = ""
digest_realm = "fdsnws"
digest_nonce_secret = "hex:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
digest_nonce_ttl_secs = 300
digest_algorithm = "SHA-256"
jwt_hs256_secret = ""
jwt_eddsa_public_key_pem = ""
jwt_eddsa_public_key_path = ""
jwt_rs256_public_key_pem = ""
jwt_rs256_public_key_path = ""
jwt_issuer = ""
jwt_audience = ""
jwt_jwks_urls = []
jwt_oidc_issuers = []
jwt_jwks_update_min_secs = 300
jwt_jwks_update_max_secs = 86400
eida_auth_enabled = true
eida_hmac_secret = ""
eida_hmac_secret_env = "CRUST_EIDA_HMAC_SECRET"
eida_token_ttl_secs = 86400

[[auth.users]]
username = "partner_ro"
password_hash = "digest_sha256:fdsnws:REPLACE_WITH_64_HEX_HA1"
allow_stations = ["XX.PRIV1", "IU.*"]

[limits]
max_uri_bytes = 2000
max_post_body_bytes = 2097152
dataselect_max_post_lines = 10000
dataselect_max_bytes = 536870912
dataselect_stream_chunk_bytes = 65536
max_concurrent_dataselect = 32
max_concurrent_station = 8
retry_after_secs = 5
station_max_objects = 1000000
event_max_results = 100000

[metrics]
prometheus_enabled = false
