# `crust-fdsnws` Plugin Guide & Setup

`crust-fdsnws` is SeedCrust's `#![forbid(unsafe_code)]`, pure-Rust **FDSN Web Services** **Plugin**, replacing SeisComP's `apps/fdsnws` (`fdsnws`) and eliminating external `scardac` and mandatory central RDBMS coupling. It serves all four FDSN v1.x specifications (**`fdsnws-dataselect` v1.1**, **`fdsnws-station` v1.1**, **`fdsnws-event` v1.2**, and **`fdsnws-availability` v1.0** plus `/fdsnws/ext/availability/1/*`), backed by an embedded pluggable SQL `AvailabilityIndexDriver`, a two-tier content-addressed `rkyv` `StationCache`, an async `EventDriver`, `Hot-Cold Stitching` via `crust-recordstream`, shared HTTP Digest/JWT/**EIDA Auth Bridge** verification via `crust-auth`, dynamically rendered ObsPy-hardened **WADL**, OpenAPI 3.1.0, and an embedded zero-CDN query Builder UI.

- **Manifest (`plugins/crust-fdsnws/plugin.toml`):** `version = "0.1.0-dev"`, `provides = ["fdsnws"]`, `consumes = ["waveform-shm", "seedlink-server"]`, `dependencies = []`, `crustcomp_api = "^0.1.0"`, `ipc_proto = "1.0"`, `os = "linux"`, `arch = "x86_64"`. Distributed in Marketplace **Bundles** `webservices` (`["crust-fdsnws"]`) and `full` (`["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"]`).
- **Config File Reference:** [crust-fdsnws Config File Reference (`etc/plugins/crust-fdsnws.toml`)](crust-fdsnws-config.md).

---

## Part 1: Plugin Documentation

### 1.1 Entrypoint, CLI Subcommands, Flags & Environment Variables

Under normal operation `crustcompd` launches `crust-fdsnws` automatically as an out-of-process static binary bound to `$CRUSTCOMP_ROOT/var/run/crust-fdsnws.sock` (`PluginRuntime` on a dedicated SDK thread). Running the `crust-fdsnws` binary directly without `crustcompd` also works (it binds only its own control UDS), **but still requires an initialized `$CRUSTCOMP_ROOT` layout** (`plugins/crust-fdsnws/defaults.toml`, `etc/`, `var/`) for 6-layer TOML config resolution.

**Global CLI Flags (`plugins/crust-fdsnws/src/main.rs`):**
- `--root <PATH>` — Override `$CRUSTCOMP_ROOT` (resolved before `CRUSTCOMP_ROOT` env var or the default root).
- `--set <KEY=VALUE>` — Repeatable startup configuration override (Layer 6). Applies to both daemon startup and `event import`.
- `-V`, `--version` / `-h`, `--help` — Print version or usage.

**Offline CLI Subcommand:**
- `crust-fdsnws event import <PATH>` — Resolves layered config (honoring `--root` and `--set`), connects to `[events].database_url`, parses a single QuakeML 1.2 XML file or recursively imports `.xml` files in strict mode from a directory (skipping dotfiles and symlinked directory cycles), idempotently upserts events keyed by `event/@publicID`, and prints:
  `imported <N> event(s) from <M> file(s) (scanned <S>, failed <F>)`.

**Environment Variables:**
- `CRUSTCOMP_ROOT` — Base directory when `--root` is omitted (default: an existing `~/.crustcomp`, then an existing `/var/lib/crustcomp`, else `~/.crustcomp`).
- `CRUSTCOMP_PLUGIN_NAME` — Override Plugin identity (default `"crust-fdsnws"`).
- `RUST_LOG` — Overrides `[logging].level` for `stderr` JSON logging when set to a valid `EnvFilter` directive.
- Custom variable named by `[auth].eida_hmac_secret_env` — Checked when `[auth].eida_hmac_secret` is empty and `eida_auth_enabled = true`; accepts `hex:<hex>` or raw trimmed UTF-8 secret bytes.
- `LIBMSEED_LEAPSECOND_FILE` — Optional leap-second table override used by `crust-mseed`.
- `LIBSLINK_CA_CERT_FILE` / `LIBSLINK_CA_CERT_PATH` — Fallback root CA PEM file/directory for upstream `slinks://` connections when `[realtime].tls_ca_file` is empty.

---

### 1.2 HTTP/TLS Listeners, Proxy URL Resolution, CORS & FDSN Commonalities

- **Independent HTTP & TLS Listeners:**
  - Plaintext HTTP (`[http].enabled = true` default): binds `[http].bind` (`127.0.0.1:8080`). Supports HTTP/1.1 and HTTP/2 cleartext via `axum::serve`.
  - Independent TLS (`[tls].enabled = false` default): binds `[tls].bind` (`127.0.0.1:8443`) using `rustls` with the workspace-standard `ring` crypto provider (zero `aws-lc`), TLS 1.2/1.3, optional HTTP/2 ALPN (`[tls].http2 = true` advertises `h2`, `http/1.1`), no client certificates, `10s` handshake timeout, and up to `256` concurrent handshakes.
  - Validation requires at least one of `[http].enabled` or `[tls].enabled` to be `true`.
- **Canonical External URL Precedence (`[http]`):**
  Used in WADL `<resources base="...">`, OpenAPI `servers`, error page `Usage` / `Request:` URLs, and Builder UI links:
  1. Non-empty `[http].public_base_url` (trailing slash stripped; must start with `http://` or `https://` with no whitespace).
  2. Trusted `X-Forwarded-Proto` (`http` or `https`) + `X-Forwarded-Host` (first comma-separated token, sanitized) — honored **only** when `[http].trust_proxy_headers = true` **and** the TCP peer IP matches `[http].trusted_proxies` (supports bare IPv4/IPv6, CIDR ranges, and IPv4-mapped IPv6 `::ffff:a.b.c.d`).
  3. Listener scheme (`http` or `https`) + sanitized `Host` header (or listener local socket address fallback).
- **CORS & Dynamic Compression:**
  - `[http].cors_allowed_origins`: empty `[]` disables CORS headers; `["*"]` or exact origin string matches emit `Access-Control-Allow-Origin`, `Vary: Origin`, `Access-Control-Allow-Methods: GET, HEAD, POST, OPTIONS`, `Access-Control-Allow-Headers: Authorization, Content-Type`, and `Access-Control-Expose-Headers: WWW-Authenticate`. Unmatched `OPTIONS` preflights return FDSN `403`.
  - `[http].compression_enabled` (`true` default): negotiates `gzip` and `zstd` via `Accept-Encoding`; always bypassed for `204` and `304`.
- **FDSN Commonalities v1.2 HTTP Hygiene:**
  - Raw request URIs longer than `[limits].max_uri_bytes` (must be `1..=2000`, default `2000`) immediately return `414 Request-URI Too Large`.
  - All `4xx`/`5xx` error responses emit the exact 5-section `text/plain; charset=utf-8` FDSN Commonalities v1.2 envelope (`Error <code>: <reason>`, detail, `Usage details are available from ...`, `Request:`, `Request Submitted:` with UTC microsecond timestamp, `Service version:`).
  - `nodata=204` (default) and `nodata=404` are honored consistently; `204 No Content` and `304 Not Modified` strip `Content-Type`, `Content-Disposition`, and `Content-Encoding` (`sanitize_empty_status_headers`).
  - POST endpoints (`dataselect`, `station`, `availability`) accept `text/plain` bodies up to `[limits].max_post_body_bytes` (`2 MiB`) and up to `[limits].dataselect_max_post_lines` (`10_000`) stream lines (`413` on overflow), `#` comments, global `key=value` parameters (disallowing GET-only stream and time keys), and 5- or 6-token stream lines (`NET STA LOC CHA START [END]`, using `--` for empty location and `*`/`?` wildcards).

---

### 1.3 Service Routes, Discovery (`WADL` / `OpenAPI`) & Prometheus `/metrics`

| Method & Route | Purpose & Behavior |
| :--- | :--- |
| `GET /healthz` | Always mounted; returns JSON `{ status, plugin, version, services }` |
| `GET /metrics` | Opt-in Prometheus text v0.0.4 exposition (`404` unless `[metrics].prometheus_enabled = true`) |
| `GET /openapi.json` | Dynamically rendered OpenAPI 3.1.0 JSON matching enabled services, `allow_miniseed3`, `event_geojson`, and EIDA `/auth` |
| `GET /` | Embedded zero-CDN HTML landing index linking active services, WADLs, OpenAPI, and builders |
| `GET /fdsnws/<svc>/1/`<br>`GET /fdsnws/<svc>/1/builder[/]` | Embedded zero-CDN service info and interactive query builder UI for `dataselect`, `station`, `event`, `availability`, and `ext/availability` |
| `GET /fdsnws/dataselect/1/{version,application.wadl}`<br>`GET\|POST /fdsnws/dataselect/1/{query,queryauth}`<br>`POST /fdsnws/dataselect/1/auth` | `fdsnws-dataselect` (`1.1.0`) waveform service + opt-in **EIDA Auth Bridge** (`auth.eida_auth_enabled = true`) |
| `GET /fdsnws/station/1/{version,application.wadl}`<br>`GET\|POST /fdsnws/station/1/query` | `fdsnws-station` (`1.1.0`) station, channel, and instrument response metadata |
| `GET /fdsnws/event/1/{version,application.wadl,query,catalogs,contributors}` | `fdsnws-event` (`1.2.0`) QuakeML 1.2 event catalog (`POST` rejected with `405` + `Allow: GET, OPTIONS`) |
| `GET /fdsnws/availability/1/{version,application.wadl}`<br>`GET\|POST /fdsnws/availability/1/{query,queryauth,extent,extentauth}` | `fdsnws-availability` (`1.0.0`) SQL-backed waveform availability |
| `/fdsnws/ext/availability/1/*` | Identical compatibility alias enabled by `[services].availability && [services].ext_availability_alias` |

- **ObsPy-Hardened `WADL`:** Every `application.wadl` is generated dynamically under namespace `http://wadl.dev.java.net/2009/02`, mirrors active config (`includerestricted` defaults, `allow_miniseed3`, `event_geojson`, `eida_auth_enabled`, `availability` integration), attaches a non-empty `<doc>` child to every `<param>`, and types `eventid` and `quality` as `xsd:string` so `ObsPy` `WADLParser` and `Pyrocko` parse cleanly.
- **Prometheus Metrics (`GET /metrics`):**
  - `crust_fdsnws_requests_total` (counter) — Total HTTP requests handled.
  - `crust_fdsnws_errors_total` (counter) — Total `4xx` and `5xx` responses emitted.
  - `crust_fdsnws_service_enabled{service="dataselect|station|event|availability"}` (gauge `1` or `0`).

---

### 1.4 `fdsnws-dataselect` v1.1 & `Hot-Cold Stitching`

- **Supported Parameters (`query` & `queryauth`):**
  - Stream & time: `network`/`net`, `station`/`sta`, `location`/`loc`, `channel`/`cha`, `starttime`/`start`, `endtime`/`end` (GET params or 5/6-token POST lines).
  - Filtering: `quality` (`D`, `R`, `Q`, `M`, or `B`; default `"B"` selects **Best available** across `D|R|Q|M` rather than literal `'B'`), `minimumlength` (`>= 0.0` seconds across merged contiguous cold+hot timelines), `longestonly` (`bool`, selects longest surviving contiguous span), `format`, `nodata` (`204|404`).
- **Output Formats & Content Negotiation:**
  - Default **miniSEED v2**: `Content-Type: application/vnd.fdsn.mseed`, `Content-Disposition: attachment; filename="crust-fdsnws-<YYYYMMDDTHHMMSS>.mseed"`. Archival or hot miniSEED v3 packets are repacked automatically into 4096 B miniSEED v2 records via `crust_mseed::repack_to_v2_records`.
  - Opt-in **miniSEED v3** (`[services].allow_miniseed3 = true`): selected by explicit `format=miniseed3` / `mseed3`, or content negotiation when `format` is omitted and `Accept: application/vnd.fdsn.mseed3` has higher `q` weight than `application/vnd.fdsn.mseed`. Emits `Content-Type: application/vnd.fdsn.mseed3` (`.mseed3`).
- **Cold Byte-Range Seeks:** Uses `AvailabilityIndexDriver` `sections.timeindex_blob` (sparse `(NsTime, byte_offset)` pairs every `subindex_secs`) to seek directly inside `[[archives]]` files (`sds`, `bud`, `dlog`, `custom`), streaming in `[limits].dataselect_stream_chunk_bytes` (`64 KiB`) chunks via `ChannelByteStream`.
- **`Hot-Cold Stitching` (`[realtime]`):**
  - Enabled when `[realtime].enabled = true` and a selection's `endtime` (or open end) reaches past indexed archive `spans.end_ns`, capped by `now - [realtime].realtime_gap_secs`.
  - **`hot_cache_secs = 0` (default):** Executes bounded on-demand SeedLink `TIME` fetches via `RecordStream` against `[realtime].seedlink_url` (`slink://` or `slinks://`, fast TCP reachability pre-check so unreachable SeedLink servers fall back cleanly to cold archive data).
  - **`hot_cache_secs > 0`:** Spawns a continuous background `RecordStream` subscriber (`source = "auto" | "shm" | "slink" | "slinks"`) populating an in-memory `HotWaveformCache` (bounded by `hot_cache_secs` retention and a `256 MiB` RAM cap) for sub-millisecond hot reads under load.
  - Overlapping cold and hot packets are deduplicated by `(source_id_urn, start_ns, sample_count)` so **archival disk records always win** over real-time packets.
- **Auth, Pre-Flight & Limits:**
  - First non-empty output chunk is produced before committing `200 OK` headers: if restricted data matched without authorization, returns `403 Forbidden`; if no data matched, returns `204`/`404` (`nodata`) with zero representation headers.
  - `[limits].dataselect_max_bytes` (`512 MiB` default) returns `413 Payload Too Large` citing the limit before/during assembly; `[limits].max_concurrent_dataselect` (`32` default) returns `503 Service Unavailable` with `Retry-After: [limits].retry_after_secs`.

---

### 1.5 `fdsnws-station` v1.1 & Two-Tier `rkyv` `StationCache`

- **Two-Tier `rkyv` `StationCache`:**
  - Compiled from `$CRUSTCOMP_ROOT/etc/inventory/` (`[inventory].inventory_dir`, recursive walk skipping dotfiles and symlinked directories, `256 MiB` per-file cap) and persisted atomically (`<name>.tmp.<pid>.<seq>` + `sync_all` + `rename`) to `var/cache/crust-fdsnws/station-cache.rkyv` (`schema_version = 2`, `512 MiB` load cap, validated safely via `rkyv::from_bytes`, hot-swapped lock-free via `ArcSwap`).
  - Auto-detects and parses **FDSN StationXML** (`<FDSNStationXML>`), **SeisComP SC3ML** (`<seiscomp>`/`.sc3ml`), and **Dataless SEED** (`.dataless`, `.seed`, `.dlsv`), compiling SEED/SC3ML response stages into canonical StationXML 1.2 `<Response>` subtrees stored once by SHA-256 content hash in Tier 2.
  - Background watcher (`notify`, `200 ms` debounce, `1000 ms` max coalesce deadline) watches `inventory_dir` (even watching an existing ancestor if `inventory_dir` is created later).
- **Supported Parameters (`GET` & `POST /fdsnws/station/1/query`):**
  - Channel & time: `network`/`net`, `station`/`sta`, `location`/`loc`, `channel`/`cha`, `starttime`/`start`, `endtime`/`end`, GET-only epoch boundaries (`startbefore`, `startafter`, `endbefore`, `endafter`), and `updatedafter` (strict spelling).
  - Geographic (`Station` level): bounding box (`minlatitude`/`minlat`, `maxlatitude`/`maxlat`, `minlongitude`/`minlon`, `maxlongitude`/`maxlon` with antimeridian wrap when `minlon > maxlon`) OR Haversine radial (`latitude`/`lat`, `longitude`/`lon`, `minradius`, `maxradius` — mutually exclusive with box; partial circle without `minradius`/`maxradius` returns `400`).
  - Level, format & flags: `level` (`network`/`net`, `station`/`sta` default, `channel`/`cha`/`chan`, `response`/`res`/`resp`), `format` (`xml` default, `text` — `level=response` + `format=text` returns `400`), `formatted` (`bool`), `includerestricted` (default `[services].station_includerestricted_default = false`), `includeavailability`, `matchtimeseries`, `nodata` (`204|404`). Legacy `format=sc3ml` is not supported.
- **Outputs, Availability Join, Caching & Limits:**
  - Streaming O(1)-RAM serialization (`64 KiB` chunks):
    - `format=xml`: FDSNStationXML (`schemaVersion="1.2"`, canonical `sourceID="FDSN:..."`, `<Response>` verbatim from Tier 2).
    - `format=text` headers:
      - `network`: `#Network|Description|StartTime|EndTime|TotalStations`
      - `station`: `#Network|Station|Latitude|Longitude|Elevation|SiteName|StartTime|EndTime`
      - `channel`: `#Network|Station|Location|Channel|Latitude|Longitude|Elevation|Depth|Azimuth|Dip|SensorDescription|Scale|ScaleFrequency|ScaleUnits|SampleRate|StartTime|EndTime`
  - `includeavailability=true` / `matchtimeseries=true` require `[services].availability = true` (`400` otherwise), read spans from the in-memory **Span Snapshot** when populated (falling back transparently to `AvailabilityIndexDriver` SQL), filter/merge spans, and inject StationXML 1.2 `<DataAvailability>` (`<Extent>`/`<Span>`).
  - Emits `ETag`, `Last-Modified`, and `Content-Disposition: inline; filename=fdsnws-station_<UTC>.<xml|txt>`. When `[inventory].conditional_requests = true` on `GET`/`HEAD`, matching `If-None-Match` or `If-Modified-Since` returns `304 Not Modified` (empty `nodata` `204`/`404` always takes precedence over `304`).
  - Enforces `[limits].station_max_objects` (`1_000_000` default -> `413`). Responses `< 64 KiB` serialize synchronously into memory (`Content-Length`) without taking a concurrency permit; responses `>= 64 KiB` stream over a 4-chunk (`256 KiB`) bounded channel gated by `[limits].max_concurrent_station` (`8` default -> `503 Service Unavailable` with `Retry-After: [limits].retry_after_secs` when saturated).

---

### 1.6 `fdsnws-availability` v1.0 & Pluggable SQL `AvailabilityIndexDriver`

> **Supported SQL backends:** SQLite, PostgreSQL, MySQL. Other databases (MariaDB included) are not recommended and are not verified.

- **Pluggable SQL Schema (`[index].database_url`):**
  - Pure-Rust runtime `sqlx` backend (zero C DB drivers) supporting **SQLite WAL** (`sqlite://var/data/crust-fdsnws/availability.db` default: single writer pool + `read_pool_size` reader pool, `synchronous = NORMAL`, `busy_timeout = 5s`), **PostgreSQL** (`postgres://` / `postgresql://`), and **MySQL** (`mysql://`; `mariadb://` is accepted as an alias but unverified).
  - Normalized tables: `archive_files` (keyed by stable FNV-1a 63-bit `root_id`), `sections` (contiguous NSLC+quality ranges with byte offsets and sparse 16-byte `(i64_ns, u64_offset)` `timeindex_blob`), and `spans` (`sample_rate`, `start_ns`, `end_ns`, `updated_ns`).
  - Recursive `notify` watches are installed before the background startup scan. The watcher queues changes up to `watch_queue_capacity` (`8192`), and queue or notification loss triggers fresh registration and reconciliation. A flush is scheduled after `watch_debounce_ms` (`2000`) of quiet, with dispatch capped by `watch_flush_max_ms` (`30000`). SQLite commits watcher writes and sweeps in chunks of up to `batch_max_files` (`512`) files and `batch_max_sections_and_spans` (`16384`) planned section and span rows, whichever comes first; a single file over the row cap is committed by itself. Periodic `[index].sweep_interval_secs` sweeps (`60s` default) run with SQLite `PASSIVE` WAL checkpoints. Indexing skips unchanged `(size, mtime, inode)` files and uses the append fast path for growing files.
  - **Span Snapshot (`ArcSwap`):** Enabled by default on SQLite and opt-in on PostgreSQL / MySQL via `[index].span_cache_external_backends = true` (default `false` preserves ADR-0008 live multi-writer reads). Bounded by `[index].span_cache_max_rows` (`250_000` default; `0` disables and clears immediately on reload; exceeding the cap drops the snapshot, logging a `WARN` once per drop condition, and falls back to SQL). Published after startup reconciliation, reloads, local watcher writes, and watch recovery. Scheduled refreshes also pick up external writes (`crust-fdsnws index sync`, shared-database nodes) at `[index].sweep_interval_secs`, or at `60s` when periodic sweeps are disabled. Query-visible lag includes ongoing work, SQL commits, and snapshot publication ([ADR-0012](../../adr/0012-span-snapshot-bounded-staleness.md)). `fdsnws-dataselect` continues reading `spans` and `sections` directly from SQL.
- **Query Contract (`/query`, `/queryauth`, `/extent`, `/extentauth` & `/fdsnws/ext/availability/1/*`):**
  - **Coverage scope:** Reports disk archive files under `[[archives]]` indexed by `AvailabilityIndexDriver` — does **not** report transient packets sitting only in the upstream `seedcrust` Ringbuffer (an intentional `v0.1.0` divergence from [ADR-0008](../../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md)'s mention of live hot-tail availability).
  - Parameters: NSLC + `--`, `starttime`/`endtime`, `quality` (`D`, `R`, `Q`, `M`, `*` comma-list), `merge` (`quality`, `samplerate`, plus `overlap` on `/query*` only — passing `overlap` to `/extent*` returns `400`), `mergegaps >= 0.0` (`/query*`), `show=latestupdate` (`/query*`; `/extent*` always includes latest update), `orderby` (`nslc_time_quality_samplerate` default, `timespancount`, `timespancount_desc`, `latestupdate`, `latestupdate_desc`), `limit >= 1`, `includerestricted` (default `[services].availability_includerestricted_default = false`), `excludetoolarge` (`/query*`, parsed and accepted for FDSN v1.0 parameter compatibility; acts as a compatibility no-op in `v0.1.0` because `crust-fdsnws` does not impose a 1,000-extent per-stream truncation cap), `format` (`text` default, `geocsv`, `json`, `request`), `nodata`.
  - Times: any date that nanosecond time can hold (1677-09-21 to 2262-04-11) is exact; a valid date outside it (2500 or 2599 for "no end") becomes the nearest time that can be held.
  - A `query` result builds spans for each selection from the index spans that touch it. A request that would build more than 1,000,000 rows gets `413`.
  - Behavior highlights: `/query*` clamps spans to `[starttime, endtime]`; `format=text` starts with the specification's header (`#Network Station Location Channel Quality SampleRate Earliest Latest ...`); `/extent*` preserves full attribute extents and includes `TimeSpans` + `Restriction` (`OPEN`/`RESTRICTED`); `geocsv` emits `#dataset: GeoCSV 2.0` / `#delimiter: |`; `json` emits `fdsnws-availability-1.0` schema JSON with numeric `"version": 1.0`; `request` emits truncation-aware selection lines with `--` empty locations.

---

### 1.7 `fdsnws-event` v1.2, `EventDriver` & QuakeML 1.2 Ingestion

- **HTTP Methods (`GET` + `OPTIONS` only):**
  - `GET /fdsnws/event/1/query`, `/catalogs`, `/contributors`, `/version`, `/application.wadl`. `POST` requests to `/query`, `/catalogs`, or `/contributors` return `405 Method Not Allowed` with `Allow: GET, OPTIONS`.
- **Internal Async `EventDriver` & QuakeML Ingestion:**
  - `SqlEventDriver` connects to `[events].database_url` (SQLite WAL, PostgreSQL, or MySQL with `utf8mb4_bin` binary case-sensitive collations on `events.public_id`, `events.mag_type`, and `event_magnitudes` keys `event_public_id`, `mag_public_id`, `mag_type` — not `catalog` or `contributor`). Designed behind the `EventDriver` trait for future `crust-bus` swapping.
  - Background ingester reconciles `[events].quakeml_dir` on startup, watches via `notify` (`150 ms` debounce), and sweeps every `[events].sweep_interval_secs`; operators can also run `crust-fdsnws event import <PATH>` offline. Applies `[events].default_catalog` / `default_contributor` when QuakeML elements omit them.
- **Query Parameters (`/query`):**
  - **Strict `eventid` rule:** Passing `eventid` cannot be combined with any other query filter (`starttime`/`endtime`, geo, depth, magnitude, `magnitudetype`, `eventtype`, `limit`, `offset`, `orderby`, `contributor`, `catalog`, `updatedafter`) -> `400 Bad Request`.
  - Spatial/scalar filters: `starttime`/`endtime`, geographic bbox/radial, `mindepth`/`maxdepth`, `minmagnitude`/`maxmagnitude`, `magnitudetype`/`magtype` (matches preferred and derived secondary magnitudes), `eventtype` (validated against all 45 QuakeML 1.2 types plus `"unknown"` for events without a type; names match as given, without synonyms), `catalog`, `contributor`, `updatedafter`.
  - Detail/pagination: `includeallorigins`/`allorigins`, `includeallmagnitudes`/`allmagnitudes`/`allmags`, `includearrivals`/`allarrivals`, 1-based `offset >= 1`, `limit >= 1` (omits SQL limit cleanly when omitted), `orderby` (`time` default, `time-asc`, `magnitude`, `magnitude-asc` with deterministic null-last + nanosecond tie-breaking), `event_max_results` (`413`), `nodata`.
  - Outputs: QuakeML 1.2 (`application/xml`, respecting `[events].hide_comments`, `hide_station_magnitudes`, and `formatted`), 14-column `format=text` (`#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType`, omitting trailing `Z`), and opt-in RFC 7946 `format=geojson` (`application/geo+json`, enabled via `[services].event_geojson = true`).

---

### 1.8 Authentication, Authorization & **EIDA Auth Bridge**

Powered by the shared `#![forbid(unsafe_code)]` `crust-auth` library:

- **HTTP Digest (RFC 7616 / RFC 2617):**
  - Required on `/queryauth` and `/extentauth`; optional on public `/query` and `/extent`.
  - Challenges advertise `digest_algorithm` (`"SHA-256"` default or `"MD5"`), `[auth].digest_realm` (`"fdsnws"` default), and stateless HMAC-signed nonces (valid for `digest_nonce_ttl_secs`, `300s` default). Each `(nonce, nc)` is accepted once; a reuse gets `401` with `stale=true`, so clients retry with a fresh nonce. A client that sends no `qop` gets one request per nonce. The record of used nonces is kept in memory, per process: it does not cover a restart, or several servers sharing one `digest_nonce_secret`.
  - Supports static `[[auth.users]]` with precomputed HA1 hashes (`digest_sha256:<realm>:<64-hex>` or `digest_md5:<realm>:<32-hex>`) AND external Apache `htdigest` files (`[auth].htdigest_path`, `username:realm:ha1` lines; note plain `sha256$<salt>$<hex>` entries in `[[auth.users]]` do not work for HTTP Digest `HA1` verification).
- **Bearer JWT & Async OIDC/JWKS (`Authorization: Bearer <JWT>`):**
  - Verifies `HS256` (`jwt_hs256_secret`), `EdDSA` (`jwt_eddsa_public_key_pem` / `_path`), `RS256` (`jwt_rs256_public_key_pem` / `_path`), and dynamic keys fetched asynchronously from `[auth].jwt_jwks_urls` and `[auth].jwt_oidc_issuers` (`/.well-known/openid-configuration`). Remote sources must be `https://` (including the discovered `jwks_uri` and redirects) and their symmetric `oct` keys are ignored; `HS256` works only with the local `jwt_hs256_secret`.
  - Enforces `exp` (required: a token without it is rejected), `nbf`, `jwt_issuer` (`iss`) when set, `jwt_audience` (`aud`) when set, and optional `stations` claim allow-lists. With `jwt_jwks_urls` or `jwt_oidc_issuers`, `jwt_audience` is mandatory and tokens verified by a remote key must carry `iss`.
- **Stateless HMAC **EIDA Auth Bridge** (`POST /fdsnws/dataselect/1/auth`):**
  - Enabled when `[auth].eida_auth_enabled = true` and `services.dataselect = true` with `eida_hmac_secret` or `eida_hmac_secret_env`.
  - Accepts a verified JWT (in `Authorization: Bearer` header or raw UTF-8 POST body) and returns short-lived `username:password` (`eida1.<b64payload>.<mac>:<secret>`, TTL bounded by `eida_token_ttl_secs`, `86400s` default) usable immediately on HTTP Digest `/queryauth` and `/extentauth` endpoints without server-side state (`ObsPy` `client.set_eida_token()`).
- **Authorization Precedence:**
  1. CrustComP `Scope` / `assign-stations` (`VisibilityState`) is always checked first.
  2. Non-restricted (`OPEN`) stations remain visible to both anonymous callers and authenticated callers holding narrow `allow_stations` lists.
  3. Restricted stations (matching `[auth].restricted_stations` globs in `NET.STA` or `NET_STA` form) require an authenticated `AuthIdentity` whose `allow_stations` / JWT `stations` (empty = all) matches.

---

### 1.9 Live Control Hooks (`crustcomp reload`, `Scope`, Station Assignment) & Footprint

| Configuration / State | Live Reload (`crustcomp reload`)? | Behavior & Caveats |
| :--- | :---: | :--- |
| `[http].public_base_url`, `trust_proxy_headers`, `trusted_proxies`, `cors_allowed_origins`, `compression_enabled` | **Yes** | Immediately read from active `ArcSwap` snapshot |
| `[services].*`, `[limits].*`, `[realtime].*`, `[auth].*`, `[metrics].prometheus_enabled` | **Yes** | Rebuilds `Authenticator`, resizes `dataselect_semaphore` and `station_semaphore` on concurrency change, updates `HotWaveformCache` (`0 <-> >0`), syncs WADL/OpenAPI |
| `[[archives]]`, `[index].subindex_secs`, `sweep_interval_secs`, `watch_enabled`, `watch_debounce_ms`, `watch_flush_max_ms`, `watch_queue_capacity`, `batch_max_files`, `batch_max_sections_and_spans`, `scan_pause_ms`, `span_cache_max_rows`, `span_cache_external_backends` | **Yes** | Reconfigures `notify` watches, runs incremental archive reconciliation, and refreshes the **Span Snapshot** (`0` or `span_cache_external_backends = false` clears immediately) *(only if indexer started at boot)* |
| `[inventory].*` (`inventory_dir`, `cache_path`, `watch_enabled`, `coordinate_precision`, `conditional_requests`) | **Yes** | Updates watcher and triggers blocking `StationCache` rebuild *(only if station watcher started at boot)* |
| `[events].hide_comments`, `hide_station_magnitudes`, `default_catalog`, `default_contributor` | **Yes** | Applied immediately on next sweep and query |
| `[events].sweep_interval_secs` | **Partial** | Re-read after each sweep or `notify` event; transitioning `0 -> >0` requires a restart (or a `quakeml_dir` filesystem event) because `sweep_interval_secs = 0` disables the periodic timer branch |
| `[http].enabled`, `[http].bind`, `[tls].*` | **No (Restart)** | HTTP and TLS `TcpListener` sockets and `TlsAcceptor` bind once at startup |
| `[index].database_url`, `read_pool_size`, `wal_autocheckpoint_pages`, `[events].database_url`, `quakeml_dir`, `watch_enabled` | **No (Restart)** | SQL connection pools and QuakeML directory watcher initialize once at startup |
| Turning a service `false -> true` under `[services]` | **No (Restart)** | Background tasks (`availability`, `dataselect`, `station`, `event`) only spawn at startup if enabled initially |
| `[logging].level` & CLI `--set` overrides | **No (Restart)** | Tracing initializes once; `on_reload` reloads TOML layers without startup `--set` flags |

- **`assign-stations` / `unassign-stations` & `set-scope`:** Monotonic `--generation` fencing and `net:<NET>`, `station:<NET.STA>`, and wildcard `Scope` rules take effect immediately across `dataselect`, `station`, `availability`, and `hot_cache`. **Caveat:** `crust-fdsnws` evaluates `Scope` with empty station `tags` (`&[]`) in `v0.1.0`, so `tag:<tag>` `Scope` rules do not match stations.

**Measured `v0.1.2` Release Footprint (`rust/MAP.md` via `crustcompd` `full` Bundle):**
- **Stripped static binary:** `18,049,456 B` (`~17.2 MiB`), `.tar.zst` package `7,249,191 B` (`~6.91 MiB`).
- **Idle `VmRSS`:** `15,880 KiB` (`~15.5 MiB`) with SQLite WAL, `StationCache`, and HTTP/TLS servers active.
- **Sustained concurrent throughput (`--release`, 400 requests across 8 workers):**
  - `fdsnws-availability` (`query`): `3,748.2 req/sec`
  - `fdsnws-station` (`format=text&level=channel`): `225.4 req/sec`
  - `fdsnws-dataselect` (`query`, `10 × 512 B` SDS records): `181.8 req/sec`

---

## Part 2: Step-by-Step Setup Guide

### Setup 1: Co-Located Full Stack Node (`full` Bundle)

Runs `seedcrust`, `crustarc`, `crust-watcher`, and `crust-fdsnws` under one `crustcompd` **Supervisor** sharing `$CRUSTCOMP_ROOT/etc/inventory/` and `$CRUSTCOMP_ROOT/var/data/archive`.

1. Install the `full` **Bundle** from the `seedcrust` **Marketplace** and sync **Inventory**:

   ```bash
   crustcomp marketplace add seedcrust https://raw.githubusercontent.com/kroniz-utab/seedcrust/development
   crustcomp plugin install --bundle full@seedcrust
   cp /path/to/stations.xml "$CRUSTCOMP_ROOT/etc/inventory/"
   crustcomp inventory sync
   ```

2. Create or verify `$CRUSTCOMP_ROOT/etc/plugins/crust-fdsnws.toml` (defaults already work out of the box with `crustarc`'s `var/data/archive` and `seedcrust` at `slink://127.0.0.1:18000`; set `hot_cache_secs > 0` if serving heavy real-time traffic):

   ```toml
   [http]
   enabled = true
   bind = "127.0.0.1:8080"
   public_base_url = "https://fdsn.example.org"

   [services]
   agency_id = "MYORG"
   source = "MyNetwork"

   [realtime]
   enabled = true
   source = "auto"
   # If seedcrust writes its SHM ring under /dev/shm, set shm_path explicitly or let
   # auto fall back cleanly to sLink below; set hot_cache_secs > 0 for persistent ring caching.
   seedlink_url = "slink://127.0.0.1:18000"
   hot_cache_secs = 3600
   ```

3. Validate config, enable all four Plugins, and start `crustcompd`:

   ```bash
   crustcomp config show crust-fdsnws
   crustcomp enable seedcrust crustarc crust-watcher crust-fdsnws
   crustcomp start
   crustcomp status
   ```

---

### Setup 2: Standalone Public / DMZ Web Services Node (`webservices` Bundle + Remote `seedcrust`)

`crust-fdsnws` does **not** need to live on the same host as `seedcrust` (its `plugin.toml` declares `dependencies = []`). You can expose `crust-fdsnws` on a public DMZ host while keeping `seedcrust` inside an internal/VPN network:

1. Install **CrustComP** and the `webservices` **Bundle** on the public DMZ host:

   ```bash
   crustcomp marketplace add seedcrust https://raw.githubusercontent.com/kroniz-utab/seedcrust/development
   crustcomp plugin install --bundle webservices@seedcrust
   ```

2. **Real-time waveforms (`fdsnws-dataselect`):** Point `[realtime]` at the internal `seedcrust` node over TLS `slinks://` (keeping `seedcrust` firewalled from the public internet) and enable `hot_cache_secs` so `crust-fdsnws` holds one persistent SeedLink stream in RAM rather than opening an upstream `TIME` connection per public HTTP request:

   ```toml
   [realtime]
   enabled = true
   source = "slink"
   seedlink_url = "slinks://internal-hub.private.net:18500"
   tls_ca_file = "/etc/ssl/certs/internal-seedlink-ca.pem"
   hot_cache_secs = 3600
   io_timeout_secs = 15
   ```

3. **Cold archives (`fdsnws-dataselect` historical windows & `fdsnws-availability`):**
   - `seedcrust`'s Ringbuffer holds only recent hours/days. Without local or mounted disk archives under `[[archives]]`, `fdsnws-availability` returns `204`/`404` because `availability` queries only indexed `[[archives]]` files (an intentional `v0.1.0` divergence from [ADR-0008](../../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md)'s mention of live hot-tail availability).
   - To serve long-term history + `fdsnws-availability` on the DMZ host, either **mount** the acquisition node's `var/data/archive` read-only over NFS/ZFS/SSHFS under `[[archives]]` (and optionally share `[index].database_url = "postgres://..."`), **or** co-install `crustarc@seedcrust` on the DMZ host to mirror archives locally over `slinks://`.
4. **Station & Event metadata:** Replicate StationXML/SC3ML/SEED files into `$CRUSTCOMP_ROOT/etc/inventory/` for `fdsnws-station`, and configure `[events].database_url` (remote PostgreSQL/MySQL or local SQLite fed via `quakeml_dir`), or set `[services].station = false` / `event = false` / `availability = false` if deploying a `dataselect`-only edge node.
5. Configure `[http].public_base_url` (or `trust_proxy_headers = true` behind Nginx/Caddy) and enable `[auth]` for any restricted streams before running:

   ```bash
   crustcomp enable crust-fdsnws
   crustcomp start
   ```

---

### Setup 3: Hardened Production HTTPS + Digest / EdDSA JWT / EIDA Bridge + Event Import

1. Precompute an RFC 7616 SHA-256 `HA1` hash (`digest_sha256:<realm>:<64-hex>`) for `[[auth.users]]` (remember: `sha256$<salt>$<hex>` entries cannot satisfy HTTP Digest auth):

   ```bash
   python3 -c '
   import hashlib
   user, realm, pw = "partner_ro", "fdsnws", "StrongPartnerPass!"
   ha1 = hashlib.sha256(f"{user}:{realm}:{pw}".encode()).hexdigest()
   print(f"digest_sha256:{realm}:{ha1}")
   '
   ```

2. Generate an Ed25519 keypair for JWT Bearer tokens and an HMAC secret for stateless Digest nonces and EIDA `/auth`:

   ```bash
   openssl genpkey -algorithm Ed25519 -out /opt/crustcomp/etc/fdsn-jwt-priv.pem
   openssl pkey -in /opt/crustcomp/etc/fdsn-jwt-priv.pem -pubout -out /opt/crustcomp/etc/fdsn-jwt-pub.pem
   export CRUST_EIDA_HMAC_SECRET="hex:$(openssl rand -hex 32)"
   ```

3. Configure `$CRUSTCOMP_ROOT/etc/plugins/crust-fdsnws.toml`:

   ```toml
   [logging]
   level = "info"

   [http]
   enabled = false

   [tls]
   enabled = true
   bind = "0.0.0.0:8443"
   cert_path = "/etc/ssl/fdsn/fullchain.pem"
   key_path = "/etc/ssl/fdsn/privkey.pem"
   http2 = true

   [services]
   dataselect = true
   station = true
   event = true
   availability = true
   allow_miniseed3 = true
   event_geojson = true
   agency_id = "NSN"
   source = "NationalSeismicNetwork"

   [index]
   database_url = "postgres://fdsn:DB_PASS@db.internal:5432/fdsn_availability"
   subindex_secs = 3600
   sweep_interval_secs = 60
   watch_enabled = true
   read_pool_size = 16

   [events]
   database_url = "postgres://fdsn:DB_PASS@db.internal:5432/fdsn_events"
   quakeml_dir = "var/data/crust-fdsnws/quakeml"
   sweep_interval_secs = 60
   watch_enabled = true
   default_catalog = "NSN"
   default_contributor = "NSN"

   [auth]
   digest_realm = "fdsnws"
   digest_algorithm = "SHA-256"
   digest_nonce_ttl_secs = 300
   restricted_stations = ["XX.*"]
   jwt_eddsa_public_key_path = "/opt/crustcomp/etc/fdsn-jwt-pub.pem"
   jwt_issuer = "https://auth.example.org"
   jwt_audience = "fdsnws"
   eida_auth_enabled = true
   eida_hmac_secret_env = "CRUST_EIDA_HMAC_SECRET"
   eida_token_ttl_secs = 86400

   [[auth.users]]
   username = "partner_ro"
   password_hash = "digest_sha256:fdsnws:REPLACE_WITH_64_HEX_HA1"
   allow_stations = ["XX.PRIV1", "IU.*"]

   [limits]
   dataselect_max_bytes = 1073741824
   max_concurrent_dataselect = 64
   retry_after_secs = 5

   [metrics]
   prometheus_enabled = true
   ```

4. Import historical QuakeML 1.2 catalogs offline (or drop `.xml` files into `quakeml_dir`), verify, and start:

   ```bash
   crust-fdsnws --root "$CRUSTCOMP_ROOT" event import /path/to/quakeml_archive/
   crustcomp config show crust-fdsnws
   crustcomp enable crust-fdsnws
   crustcomp start
   ```

---

### Verification Checklist

```bash
BASE="http://127.0.0.1:8080"

# 1. Health, OpenAPI, versions & ObsPy-hardened WADLs
curl -fsS "$BASE/healthz"
curl -fsS "$BASE/openapi.json" | head -n 20
for svc in dataselect station event availability; do
  printf "%s version: " "$svc"
  curl -fsS "$BASE/fdsnws/$svc/1/version"
  echo
  curl -fsS "$BASE/fdsnws/$svc/1/application.wadl" | grep -q "<application"
done

# 2. StationXML 1.2 & pipe-delimited station text (includes ScaleFrequency)
curl -fsS "$BASE/fdsnws/station/1/query?level=channel&format=text" | head -n 10
curl -fsS "$BASE/fdsnws/station/1/query?level=response&formatted=true" | head -n 30

# 3. Availability & Dataselect
curl -fsS "$BASE/fdsnws/availability/1/extent" | head -n 10
curl -fsS "$BASE/fdsnws/availability/1/query?format=json&merge=quality" | head -n 10
curl -fsS -o /tmp/test.mseed "$BASE/fdsnws/dataselect/1/query?net=IU&sta=ANMO&starttime=2024-06-15T12:00:00Z&endtime=2024-06-15T12:05:00Z"

# 4. Events (GET allowed, POST strictly 405 with Allow: GET, OPTIONS)
curl -fsS "$BASE/fdsnws/event/1/query?format=text&limit=5"
curl -i -s -X POST "$BASE/fdsnws/event/1/query" | grep -E "^(HTTP/|allow:)" -i

# 5. Metrics (when prometheus_enabled = true)
curl -fsS "$BASE/metrics"

# 6. Full Rust Supervisor E2E + optional .venv ObsPy / fdsnws_fetch parity suite
./scripts/run-fdsnws-e2e.sh
```
