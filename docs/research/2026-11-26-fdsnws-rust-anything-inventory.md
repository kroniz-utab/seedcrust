# `rust-anything` Analysis Inventory: SeisComP `fdsnws`

Measured inventory and porting analysis for `crust-fdsnws` (`feature/crust-fdsnws`, Wayfinder [#32](https://github.com/kroniz-utab/seedcrust/issues/32), settled architectural decisions [#35](https://github.com/kroniz-utab/seedcrust/issues/35) and [#36](https://github.com/kroniz-utab/seedcrust/issues/36)). All metrics below were collected directly from the external read-only `reference/seiscomp-main` checkout using `rust-anything 3.3.0` (`rust-anything/analyze@1`) and verified against the Python source files under `apps/fdsnws/`.

---

## 1. Reference Checkout & Directory Layout

`reference/seiscomp-main` is a strictly read-only external reference checkout. No modifications or `rust-anything bridge`/`enable` commands were executed inside `reference/`.

| Field | Value |
| :--- | :--- |
| **Local Path** | `reference/seiscomp-main` (branch `v7`, target subtree: `reference/seiscomp-main/apps/fdsnws`) |
| **Upstream URL** | `https://github.com/SeisComP/main.git` (`origin`, branch `v7`) |
| **Commit SHA** | `44d0fb33e2734605533d7c88eb049ecd31326eb0` (`44d0fb3`) |
| **Commit Date** | `2026-11-19` |
| **Commit Subject** | `[scmag] Flush pending messages before attempting the autoshutdown` |
| **Total Lines (`apps/fdsnws`)** | `29,888` across Python sources, docs, configs, static `share/` assets, and `test/` fixtures |

### `reference/seiscomp-main/apps/fdsnws/` Directory Layout

- **Build, Config, & Docs (4 files, 1,197 lines):**
  - `CMakeLists.txt` (40 lines) — installs `fdsnws` executable, `initd.py`, `fdsnws/` package, `share/`, and `descriptions/*.xml`, and registers 7 CTest HTTP tests.
  - `config/fdsnws.cfg` (17 lines) — default `plugins = ${plugins}, fdsnxml`, `recordstream = sdsarchive://@ROOTDIR@/var/lib/archive`, `recordBulkSize = 102400`.
  - `descriptions/fdsnws.rst` (773 lines), `descriptions/fdsnws.xml` (367 lines) — full SeisComP operator documentation and configuration parameter schema.
- **Top-Level Python Entry Points (2 files, 1,814 lines):**
  - `fdsnws.py` (1,757 lines) — `FDSNWS(seiscomp.client.Application)` server entry point, Twisted `reactor.run()`, `UserDB`, `Access`, `DataAvailabilityCache`, inventory cloning/filtering (`stationFilter`/`dataSelectFilter`), coordinate precision obfuscation, and HTTP resource tree assembly.
  - `initd.py` (57 lines) — `Module(seiscomp.kernel.Module)` sysv/init reload wrapper (`SIGHUP` + `.reload` lockfile polling).
- **`fdsnws/` Python Service Package (14 files, 6,396 raw lines / 5,315 analyzer LOC):**
  - `__init__.py` (0 lines) — empty package marker.
  - `authresource.py` (85 lines) — GnuPG-decrypted EIDA `POST /fdsnws/dataselect/1/auth` handler.
  - `availability.py` (1,445 lines) — `fdsnws-availability` v1.0 `/query`, `/queryauth`, `/extent`, `/extentauth` plus `@DataSegment` SQL queries, segment merging, ordering, and `text`/`geocsv`/`json`/`request` writers.
  - `dataselect.py` (796 lines) — `fdsnws-dataselect` v1.1 `GET`/`POST`, `fastsds://` and `RecordStream` readers, `mseedlite` network override, and Twisted `IPushProducer` streaming.
  - `event.py` (1,175 lines) — `fdsnws-event` v1.2 `GET`, dynamic `@Event`/`@Origin`/`@Magnitude`/`@FocalMechanism` SQL builder, Haversine distance filtering, and `qml1.2`/`qml1.2rt`/`sc3ml`/`csv`/`text` serialization.
  - `fastsds.py` (216 lines) — direct SDS filesystem reader (`SDS`), interpolation binary search (`__time2recno`), and fixed-record-length miniSEED chunking via `seiscomp.mseedlite`.
  - `http.py` (296 lines) — Twisted Web `BaseResource`, `ServiceVersion`, `WADLFilter`, `ListingResource`, `DirectoryResource`, `NoResource`, `Site` CORS wrapper, and 5-block FDSN error formatter.
  - `jwt.py` (213 lines) — OIDC discovery + JWKS fetch (`urllib.request.urlopen`), PyJWT decoding, and Twisted `ICredentialFactory`/`ICredentialsChecker`/`IRealm` adapters.
  - `log.py` (101 lines) — threaded rotating access log (`Queue` + daily file rotation).
  - `reqlog.py` (140 lines) — JSON request log (`TimedRotatingFileHandler`, `bzip2` subprocess compression, salted MD5 `userID`, optional `GeoIP` country lookup).
  - `reqtrack.py` (179 lines) — `RequestTrackerDB` sending `ArclinkRequest`/`ArclinkLog` notifier messages over SeisComP messaging.
  - `request.py` (613 lines) — `RequestOptions` shared query parser (`GET`/`POST` `text/plain`, wildcard/glob matching, `Time` window matching, `Geo.BBox`/`Geo.BCircle` geometry).
  - `station.py` (936 lines) — `fdsnws-station` v1.1 `GET`/`POST` across `network`/`station`/`channel`/`response`, `If-Modified-Since` conditional 304, `DataAvailability` extent inclusion, and `fdsnxml`/`staxml`/`sc3ml`/`text` output.
  - `utils.py` (201 lines) — Twisted thread-marshaling helpers (`writeTS`, `writeTSBin`, `onFinish`, `onCancel`, `onResponseFailure`), `Sink(seiscomp.io.ExportSink)`, `AccessLogEntry`, and `stringToDatetime` compatibility wrapper.
- **`share/` Static Web, WADL & Builder Assets (24 files):**
  - Service landing pages: `dataselect.html` (50), `station.html` (55), `event.html` (78), `availability.html` (60), `favicon.ico` (8).
  - Query builders & client assets: `dataselect-builder.html` (129), `station-builder.html` (186), `event-builder.html` (221), `availability-builder-query.html` (148), `availability-builder-extent.html` (131), `css/fdsnws.css` (73), `js/event-time-selection.js` (171), `js/fdsnws-query.js` (160), `js/tcal/*` (`100+355+imgs`).
  - WADL & XML endpoints: `dataselect.wadl` (65), `station.wadl` (95), `event.wadl` (169), `availability.wadl` (150), `catalogs.xml` (2), `contributors.xml` (2).
- **`test/` Integration Suite & Golden Fixtures (65 files):**
  - Runners & harnesses: `CMakeLists.txt` (51), `fdsnwstest.py` (443), `station.py` (13), `test-static.py` (116), `test-station.py` (82), `test-station-conditional.py` (235), `test-station-precision.py` (50), `test-dataselect.py` (91), `test-availability.py` (114), `test-event.py` (125).
  - Golden data under `test/data/`: `fdsnws.htpasswd`, `seiscomp.sqlite3`, `stationFilter.cfg`, `post/*`, `results/*`, `sds/*`.

---

## 2. `rust-anything` Tooling & Summary Matrix

- **Tool version:** `rust-anything 3.3.0` (JSON schema: `rust-anything/analyze@1`)
- **Commands executed:**
  1. `rust-anything analyze reference/seiscomp-main/apps/fdsnws --lang python --whole-app --json`
  2. `rust-anything analyze reference/seiscomp-main/apps/fdsnws/fdsnws --lang python --json`

| Target | Lang | Shape | Pkgs | Src Files | Test Files | LOC | Units | Ready | Caution | Blocked | Keep | Parse Errs |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `apps/fdsnws` (`--whole-app`) | `python` | `library` | 1 | 16 | 9 | 6,829 | 3 | 0 | 3 | 0 | 0 | 0 |
| `apps/fdsnws/fdsnws` (pkg-level) | `python` | — | 1 | 14 | 0 | 5,315 | 14 | 4 | 10 | 0 | 0 | 0 |

### Cross-Run Observations

- **Zero `blocked`, `keep`, or parse errors:** Both runs parsed 100% of Python files cleanly (`parse_errors: 0`, `runtime: "portable"`).
- **Whole-app shape detection (`library`):** `rust-anything --whole-app` classified `apps/fdsnws` as `library` (`"no main and no server: the package's public API"`), emitting decision `D1` to preserve public exports. In reality, `fdsnws.py` is a long-running Twisted HTTP daemon launched directly at module top level (`fdsnwsApp = FDSNWS(len(sys.argv), sys.argv); sys.exit(fdsnwsApp())` without `if __name__ == "__main__":`) using `twisted.web` rather than a Flask/FastAPI/uvicorn pattern recognized by `rust-anything`. Under `crust-fdsnws`, the target shape is an async HTTP/TLS server plugin (`axum` + `tokio-rustls`) implementing `crust-plugin-sdk`.
- **Direct tests per unit:** Although `--whole-app` discovered 9 test files under `test/`, `direct_tests` is `0` on every unit in both runs because `test/*.py` exercises the server over live HTTP (`requests.get`/`post` via `FDSNWSTest`) rather than importing individual `fdsnws/*.py` functions.
- **Granularity difference:** `--whole-app` collapses all 14 modules inside `fdsnws/` into one 5,315-LOC `caution` unit (score `0`, exports `44`, bridgeable `13`), whereas running directly on `apps/fdsnws/fdsnws` exposes all 14 module units (`4 ready`, `10 caution`).

---

## 3. Per-Unit Analysis, `start_here` & Wave Order

### 3.1 Whole-App Run (`apps/fdsnws --whole-app`, 3 Units)

- **`start_here`:** `["fdsnws.py", "fdsnws/"]`
- **Reported Wave Pieces:** Wave 0 (`fdsnws.py`, `initd.py` — 1,514 LOC, `tangled: false`) -> Wave 1 (`fdsnws/` — 5,315 LOC, `tangled: false`, `internal_deps: ["fdsnws.py"]`).

| Unit ID | Status | Score | Wave | LOC | Exports | Bridgeable | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `fdsnws.py` | `caution` | 16 | 0 | 1,473 | 7 | 4 | `string-offsets:3`, `unordered-iteration:3`, `dynamic-typing:25`, `class-inheritance:2`, `integer-semantics:1`, `exceptions:79`, `clock-and-random:2`; `fan_in: 1`, `priority: 26`. Twisted `reactor` entry point, `UserDB`, `Access`, `DataAvailabilityCache`, `FDSNWS` config/filtering. |
| `initd.py` | `caution` | 95 | 0 | 41 | 1 | 0 | `dynamic-typing:1`, `class-inheritance:1`; `priority: 65`. `seiscomp.kernel.Module` `SIGHUP`/PID reload wrapper; `JS-shaped` export (`Module` class). Obsoleted by `crustcomp` supervisor — do not port. |
| `fdsnws/` | `caution` | 0 | 1 | 5,315 | 44 | 13 | `string-offsets:16`, `unordered-iteration:11`, `dynamic-typing:182`, `generators:44`, `class-inheritance:29`, `division-semantics:15`, `integer-semantics:2`, `concurrency:1`, `exceptions:105`, `clock-and-random:8`; `priority: 19`. Subpackage broken down in Section 3.2. |

### 3.2 Package-Level Run (`apps/fdsnws/fdsnws`, 14 Units)

- **`start_here`:** `["reqlog.py", "reqtrack.py", "utils.py"]`
- **Totals:** `5,315` LOC, `44` exports, `13` directly bridgeable exports (`pyo3`), `0` direct unit tests.

| Unit ID | Status | Score | Wave | LOC | Exports | Bridgeable | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `__init__.py` | `ready` | 100 | 0 | 0 | 0 | 0 | Empty leaf package marker (`priority: 50`). |
| `fastsds.py` | `caution` | 66 | 0 | 164 | 1 | 0 | `string-offsets:2`, `generators:10`, `dynamic-typing:7`, `division-semantics:3`, `exceptions:1`; `fan_in: 1`, `priority: 56`. Leaf exporting `SDS` class (`JS-shaped`); interpolation binary search (`__time2recno`) + SDS path rendering (`seiscomp.mseedlite`). |
| `jwt.py` | `caution` | 67 | 0 | 158 | 3 | 0 | `dynamic-typing:12`, `class-inheritance:6`, `exceptions:9`, `clock-and-random:3`; `priority: 46`. Leaf; OIDC/JWKS fetch (`urlopen`), PyJWT decode, Twisted `ICredentialFactory`/`IRealm`/`ICredentialsChecker` (`zope.interface`). |
| `log.py` | `caution` | 85 | 0 | 82 | 1 | 0 | `dynamic-typing:4`, `division-semantics:4`, `concurrency:1`, `exceptions:2`; `priority: 57`. Leaf; `Queue` + daemon thread daily rotating file logger. Replace with `crust-logging` (`tracing`). |
| `reqtrack.py` | `ready` | 63 | 0 | 153 | 3 | 1 | `string-offsets:4`, `dynamic-typing:11`, `class-inheritance:1`, `integer-semantics:1`, `division-semantics:1`; `fan_in: 1`, `priority: 51`, `start_here`. Leaf; `RequestTrackerDB` sending `ArclinkLog`/`ArclinkRequest` over SeisComP messaging. Legacy Arclink tracking — skip in `crust-fdsnws`. |
| `utils.py` | `ready` | 60 | 0 | 155 | 12 | 10 | `string-offsets:1`, `dynamic-typing:15`, `class-inheritance:1`, `exceptions:2`; `fan_in: 8`, `priority: 41`, `start_here`. Leaf; 10/12 AST-bridgeable exports, but internally bound to `reactor.callFromThread`, `seiscomp.client.Application`, `seiscomp.io.ExportSink`, and `socket.gethostbyaddr`. |
| `http.py` | `caution` | 51 | 1 | 229 | 8 | 0 | `string-offsets:3`, `dynamic-typing:21`, `class-inheritance:7`, `division-semantics:3`; `fan_in: 5`, `priority: 41`; imports `utils.py`. Twisted Web `Resource`/`Site` CORS wrapper, 5-block FDSN error template, and `WADLFilter`. |
| `reqlog.py` | `ready` | 76 | 1 | 115 | 3 | 2 | `string-offsets:2`, `dynamic-typing:8`, `class-inheritance:1`, `exceptions:2`, `clock-and-random:2`; `priority: 51`, `start_here`; imports `utils.py`. JSON request logger spawning `bzip2` via `subprocess.Popen` + optional `GeoIP`. |
| `request.py` | `caution` | 52 | 1 | 509 | 1 | 0 | `unordered-iteration:1`, `dynamic-typing:21`, `division-semantics:4`, `exceptions:23`; `fan_in: 4`, `priority: 43`; imports `utils.py`. Single `RequestOptions` class (`bridgeable: 0`), but holds core FDSN GET/POST `text/plain` parsing, wildcards (`--` empty loc), `Time` matching, and `Geo.BBox`/`BCircle` math. |
| `authresource.py` | `caution` | 75 | 2 | 66 | 1 | 0 | `string-offsets:1`, `dynamic-typing:2`, `class-inheritance:1`, `exceptions:2`, `clock-and-random:2`; `priority: 49`; imports `http.py`, `utils.py`. EIDA `/auth` PGP token decryptor (`gnupg.GPG`). Replaced by stateless HMAC EIDA `/auth` bridge. |
| `availability.py` | `caution` | 28 | 2 | 1,214 | 6 | 0 | `string-offsets:1`, `dynamic-typing:32`, `generators:8`, `class-inheritance:6`, `exceptions:10`; `priority: 24`; imports `http.py`, `request.py`, `utils.py`. Lowest score in package; couples `DataAvailabilityCache` + `@DataSegment` SQL + Twisted `deferToThread` with pure span merge/sort/format logic. |
| `dataselect.py` | `caution` | 39 | 2 | 640 | 3 | 0 | `string-offsets:2`, `dynamic-typing:19`, `generators:18`, `class-inheritance:2`, `integer-semantics:1`, `exceptions:15`, `clock-and-random:1`; `priority: 33`; imports `fastsds.py`, `http.py`, `reqtrack.py`, `request.py`, `utils.py`. `IPushProducer` streaming + `fastsds://` / `RecordStream` + `mseedlite` net override. |
| `event.py` | `caution` | 42 | 2 | 1,019 | 1 | 0 | `unordered-iteration:5`, `dynamic-typing:14`, `class-inheritance:2`, `exceptions:14`; `priority: 31`; imports `http.py`, `request.py`, `utils.py`. Dynamic `@Event`/`@Origin` SQL generator + Haversine circle subquery + `Exporter` (`qml1.2`, `qml1.2rt`, `sc3ml`, `csv`) + `text`. |
| `station.py` | `caution` | 39 | 2 | 811 | 1 | 0 | `unordered-iteration:5`, `dynamic-typing:16`, `generators:8`, `class-inheritance:2`, `exceptions:25`; `priority: 34`; imports `http.py`, `request.py`, `utils.py`. Deep-clones `seiscomp.datamodel` trees across 4 levels + `Exporter` (`fdsnxml`, `staxml`, `sc3ml`) + `text` + `If-Modified-Since` 304. |

### 3.3 `rust-anything` Wave Order vs. Recommended `crust-fdsnws` Port Wave Order

- **`rust-anything` AST Wave Order (`fdsnws/`):**
  - **Wave 0 (6 units, 712 LOC):** `__init__.py`, `fastsds.py`, `jwt.py`, `log.py`, `reqtrack.py`, `utils.py`
  - **Wave 1 (3 units, 853 LOC):** `http.py`, `reqlog.py`, `request.py`
  - **Wave 2 (5 units, 3,750 LOC):** `authresource.py`, `availability.py`, `dataselect.py`, `event.py`, `station.py`
- **Recommended Engineering Port Wave Order (aligned with `#32`, `#35`, `#36`):**
  - **Excluded / Replaced Infrastructure (do not port 1:1):** `initd.py` (`crustcomp` supervisor), `reqtrack.py` (Arclink DB logging), `reqlog.py` (GFZ-specific `bzip2`/`GeoIP` JSON logger), `log.py` (`crust-logging` `tracing`), `authresource.py` PGP/GnuPG path (replaced by stateless HMAC `/auth` in planned `crust-auth`).
  - **Engineering Wave 0 — Shared Auth, Config, & FDSN Request Core:**
    - Extract `#![forbid(unsafe_code)]` `crates/crust-auth` (HTTP Digest `HA1`, JWT/JWKS validation via `ring`, stateless HMAC EIDA `/auth`, `ScopeFilter` bridge).
    - Implement `crust-fdsnws` config (`defaults.toml`, `plugin.toml`, `marketplace.toml` `webservices` + `full` bundles) and core HTTP/query engine (`request.py` GET/POST `text/plain` parser, wildcard/time/geo filters, `http.py` 5-line FDSN error template, `public_base_url` / trusted proxy resolution).
  - **Engineering Wave 1 — Pluggable Availability Index & Archive Reader:**
    - Build `AvailabilityIndexDriver` (`sqlx` with `tls-rustls`: SQLite WAL default `var/data/crust-fdsnws/availability.db` + Postgres/MySQL support), `(size_bytes, mtime_ns, inode)` append-only fast-path scanner, `notify` watcher + 60s background sweep, replacing `fastsds.py` + `scardac`.
  - **Engineering Wave 2 — `fdsnws-availability` v1.0 & `fdsnws-dataselect` v1.1:**
    - Implement `availability.py` semantics (`/query`, `/queryauth`, `/extent`, `/extentauth`, `merge`, `mergegaps`, `orderby`, `limit`, `show=latestupdate`, `includerestricted`, `text`/`geocsv`/`json`/`request`, `/fdsnws/ext/availability/1/*` alias).
    - Implement `dataselect.py` semantics (byte-range archival miniSEED v2 reads via `crust-mseed`, native `quality`/`minimumlength`/`longestonly` pruning, `repack_to_v2_records`, opt-in `format=miniseed3`, hot-cold stitching via `crust-recordstream` `slink://`/`shm://` with deduplication `(source_id, start_time_ns, sample_count, format_version)`, streaming `64 KiB` buffer, `413`/`503` limits).
  - **Engineering Wave 3 — `fdsnws-station` v1.1 & `fdsnws-event` v1.2:**
    - Implement `station.py` semantics (`crust-inventory` `rkyv` for fast geometry + direct `$CRUSTCOMP_ROOT/etc/inventory/` StationXML 1.2 streaming via `quick-xml` for `level=response` and `restrictedStatus`, `text` pipe output, `If-Modified-Since` 304, `includeavailability`/`matchtimeseries`).
    - Implement `event.py` semantics (`EventDriver` trait over `sqlx` SQLite + configurable `database_url`, streaming QuakeML 1.2 via `quick-xml`, `text` pipe output, opt-in GeoJSON).
  - **Engineering Wave 4 — Discovery, TLS, & Hardening:**
    - Serve ObsPy-hardened `application.wadl` (with `<doc>` tags, `xsd:string` IDs, matching `<resource>` entries), `/version`, static/modern query builder UIs (`share/`), `/openapi.json`, independent `[http]` + `[tls]` (`tokio-rustls` HTTP/2), and Prometheus `/metrics`.

---

## 4. External Dependencies & CrustComP/SeedCrust Crate Mapping

`rust-anything` detects third-party imports across both runs (`7` unique packages in `--whole-app`: `2 good`, `0 partial`, `0 none`, `5 unknown`). Note that in the `fdsnws/` package-only run, `jwt` was omitted from `dependencies` because `fdsnws/jwt.py` shadowed module lookup, whereas `--whole-app` captured `jwt` (`used_by: 2`).

### 4.1 `fit = good` (2 Dependencies)

| External Dep | Used By (Whole / Pkg) | `rust-anything` Suggestion | Settled `crust-fdsnws` / Workspace Mapping (`#35`/`#36`) | Alignment Notes |
| :--- | :---: | :--- | :--- | :--- |
| `dateutil` | 1 / 2 (`authresource.py`, `dataselect.py`) | `jiff` | **`crust-mseed::NsTime`** (primary ISO 8601 + nanosecond timestamp core) + minimal HTTP date / `jiff` or `httpdate` if needed for RFC 1123 `Last-Modified`/`If-Modified-Since` and JWT `exp`/`nbf`. | Avoid pulling heavy calendar crates solely for ISO parsing since `crust-mseed::NsTime` already handles leap-second-aware FDSN/miniSEED timestamps. |
| `jwt` (`PyJWT >= 2`) | 2 / 0* (`fdsnws.py`, `fdsnws/jwt.py`) | `jsonwebtoken` | **Planned `crates/crust-auth`** (`ring 0.17` + `base64` + `serde_json`, or `jsonwebtoken` over `ring`) + async OIDC/JWKS fetch via `reqwest` (`rustls-tls`) or `hyper-rustls`. | `plugins/seedcrust/src/auth.rs` already verifies HS256/EdDSA/RS256 JWTs with `ring 0.17`; extract to `#![forbid(unsafe_code)]` `crates/crust-auth` and add JWK-to-key lookup + `iss`/`aud`/`kid` JWKS caching (`update_min`/`update_max`). (*Shadowed by `fdsnws/jwt.py` in pkg-only run.) |

### 4.2 `fit = partial` and `fit = none` (0 Dependencies)

`rust-anything 3.3.0` reported **0** `partial` and **0** `none` dependencies in both runs.

### 4.3 `fit = unknown` (5 Dependencies — Require Custom Implementation or SDK Alignment)

| External Dep | Used By (Whole / Pkg) | Target Status | Settled `crust-fdsnws` / Workspace Crate Mapping (`#35`/`#36`) | Required Custom Work / SDK Gap |
| :--- | :---: | :---: | :--- | :--- |
| `seiscomp` | 3 / 11 (all except `__init__.py`, `log.py`, `reqlog.py`) | Flagged (`unknown`) | **Split across 8 Rust crates / SDK boundaries:**<br>1. `seiscomp.client`/`system` -> **`crust-plugin-sdk` + `crust-config` + `tokio::signal`**<br>2. `seiscomp.datamodel` (inventory) -> **`crust-inventory`** (`rkyv` `MmapInventory`) + direct `$CRUSTCOMP_ROOT/etc/inventory/` parser via **`quick-xml`**<br>3. `seiscomp.datamodel` (`DataAvailability`/`DataSegment`) -> **`sqlx`** (`AvailabilityIndexDriver`: SQLite WAL default, Postgres/MySQL, `tls-rustls`) + **`notify`**<br>4. `seiscomp.datamodel` (`Event`/`Origin`/`Pick`) -> internal **`EventDriver`** trait over **`sqlx`**<br>5. `seiscomp.io` (`RecordStream`) -> **`crust-recordstream`** (`shm://`, `slink://`, `slinks://`, `auto`) + direct `[[archives]]` byte-range I/O<br>6. `seiscomp.io.Exporter` (`fdsnxml`/`qml1.2`) -> **`quick-xml`** streaming writer (`sc3ml` dropped)<br>7. `seiscomp.mseedlite` / `core::Time` / `math::delazi` -> **`crust-mseed`** (`repack_to_v2_records`, `NsTime`, `SourceId`) + pure-Rust Haversine/WGS84 `delazi`<br>8. `seiscomp.logging` / `kernel` -> **`crust-logging`** (`tracing`) + `crustcomp` supervisor | **SDK Alignment Gap (`kroniz-utab/crustcomp#22`):**<br>- `crust-inventory` (`var/cache/inventory.rkyv`) omits full poles/zeros, FIR coefficients, multi-stage response cascades, and `restrictedStatus` needed for `fdsnws-station` `level=response` and `includerestricted`; `crust-fdsnws` must parse `$CRUSTCOMP_ROOT/etc/inventory/` directly (or cache responses) until/unless SDK expands.<br>- `crustcomp` currently lacks `crust-bus`/`crust-event` SDK traits, so `crust-fdsnws` defines an internal `EventDriver` backed by SQLite + QuakeML 1.2 in `v0.1.2`. |
| `twisted` | 2 / 10 (all except `__init__.py`, `fastsds.py`, `log.py`, `reqlog.py`) | Flagged (`unknown`) | **`axum 0.8` + `tokio 1` + `tokio-rustls 0.26` + `rustls 0.23`** (HTTP/1.1 + HTTP/2 TLS, streaming `Body::from_stream` replacing `IPushProducer` + `deferToThread`), `tower-http` (CORS, static files/compression), **planned `crates/crust-auth`** (Digest + JWT extractors replacing `twisted.cred` / `guard.HTTPAuthSessionWrapper`). | Custom Axum middleware/extractors needed for: FDSN 5-line `text/plain` error body, `nodata=204|404` rewriting, `414` 2000-byte URI cap, `413`/`503` + `Retry-After` limits, and `public_base_url` > trusted proxy > `Host` resolution. |
| `zope` (`zope.interface`) | 2 / 3 (`availability.py`, `dataselect.py`, `jwt.py`) | Flagged (`unknown`) | **Idiomatic Rust traits** (`axum::extract::FromRequestParts`, `futures::Stream` / `tokio_stream`, `AvailabilityIndexDriver`, `EventDriver`). | Zero runtime crate needed; purely Python interface boilerplate (`IRealm`, `ICredentialsChecker`, `ICredentialFactory`, `IPushProducer`). |
| `gnupg` (`python-gnupg`) | 1 / 1 (`authresource.py`) | Flagged (`unknown`) | **Planned `crates/crust-auth`** (`ring::hmac`) implementing opt-in stateless HMAC EIDA `POST /fdsnws/dataselect/1/auth`. | **Deliberate architecture change (`#32`/`#35`):** Replaces external `gpg` subprocess + OpenPGP keyring with stateless HMAC Digest issuance for ObsPy `set_eida_token()`. Full OpenPGP token decryption is out of scope for `v0.1.2` (would need `pgp`/`sequoia-openpgp` if later required). |
| `geoip` (`GeoIP`) | 1 / 1 (`reqlog.py`) | Flagged (`unknown`) | **Not ported in `v0.1.2`** (use structured **`crust-logging`** / `tracing` access logs; if IP country enrichment is added later, use `maxminddb`). | Legacy `libGeoIP` `.dat` library is obsolete and only imported lazily when GFZ `requestLog` is enabled (`fdsnws.py:1430`). |

### 4.4 Implicit / Stdlib Dependencies Observed in Source Inspection

Manual inspection of `fdsnws.py` and `fdsnws/*.py` identified five stdlib/implicit couplings that `rust-anything` does not flag in the external dependency table but directly impact crate selection:

1. **MD5 for HTTP Digest (`twisted.cred` `DigestCredentialFactory("MD5", ...)` at `fdsnws.py:1748`, `hashlib.md5` at `reqlog.py:36`):**
   - `ring 0.17` intentionally omits MD5. To maintain `#![forbid(unsafe_code)]` RFC 7616/2617 HTTP Digest interoperability (`algorithm=MD5` used by ObsPy/`requests`/`fdsnws_fetch`, plus `SHA-256` via `ring`) inside planned `crates/crust-auth`, add pure-Rust **`md-5`** (RustCrypto) alongside `ring`.
2. **Synchronous `urllib.request.urlopen` (`jwt.py:67-70`):**
   - Blocks the caller thread during OIDC `.well-known/openid-configuration` and JWKS fetches. Replace with async **`reqwest`** (`rustls-tls`, no OpenSSL) or **`hyper-rustls`** inside `tokio`.
3. **Python `fnmatch.fnmatchcase` (`request.py:97`, `fdsnws.py:1629`):**
   - Reuse **`crust_slink_proto::glob_match`** (or promote to a shared helper in `crust-auth`), verifying `*`/`?` case sensitivity and `--` empty-location handling match `RequestOptions.Channel.match`.
4. **`configparser` INI parsing (`fdsnws.py:1521` for `stationFilter` / `dataSelectFilter`):**
   - Replaced by **`toml`** + **`crust-config`** + **`crust_plugin_sdk::ScopeFilter`** (optionally add a small INI import adapter if migrating `stationFilter.cfg`).
5. **Blocking `socket.gethostbyaddr` (`utils.py:195`) & `subprocess.Popen(["bzip2", ...])` (`reqlog.py:24`):**
   - Drop synchronous reverse-DNS lookups on every access log line and `bzip2` subprocess log rotation; use non-blocking `tracing` output to `stderr`.

---

## 5. `$rust-anything` Oracle & Verification Strategy

Inspection of the 14 package files shows that `rust-anything`'s `bridgeable` metric requires filtering before designing oracles:
- `utils.py` has `10/12` AST-bridgeable exports, yet nearly every function directly invokes `twisted.internet.reactor.callFromThread`, `seiscomp.client.Application.Instance()`, or `seiscomp.logging`.
- Conversely, the highest-value pure algorithms (query parsing, wildcard matching, bounding box/circle geometry, `text/plain` POST parsing, availability span merging/jitter/sorting, formatters, SDS path math, and `Access` authorization) sit inside classes (`request.py`, `availability.py`, `fastsds.py`, `fdsnws.py`) flagged `bridgeable: 0` because of Python class exports (`JS-shaped`).

Consequently, verification must be split into two distinct tiers:

### Tier 1: Pure-Logic Units & Functions — Direct Python-vs-Rust Differential Oracles (`rust-anything` / Fixture Diff)

Target pure or near-pure logic where Python methods can be driven directly (via `rust-anything record`/`diff` on extracted pure wrappers or deterministic Python-vs-Rust JSON fixture runners inside `rust/oracles/` — keeping `reference/` strictly read-only) without booting Twisted or a SeisComP database:

| Source File & Symbols | Extracted Pure Logic Scope | External Stubs Needed (if any) | Rust Target & Differential Check |
| :--- | :--- | :--- | :--- |
| `request.py` (`RequestOptions.Channel.match`, `Time.match`, `Geo.BBox`, `Geo.BCircle.calculateBBox`, `Geo.match`, `parseInt`, `parseFloat`, `parseBool`, `parseChannelChars`, `parseGET`, `parsePOST`) | Wildcard/glob matching (`*`, `?`, `,`, `--` empty loc), `FloatChars` rejection of scientific notation, epoch window filters, `BCircle` outer bbox + pole clamping + dateline crossing (`minLon > maxLon`), spherical `delazi`, GET case folding & aliases, POST `text/plain` `key=value` + 5/6-token stream lines | Minimal Python shims for `seiscomp.core.Time` (ISO/microsecond timestamp), `seiscomp.math.delazi` (WGS84/spherical), and `twisted.web.http.NO_CONTENT` (`204`) | `crust-fdsnws` query parser & geo filter: differential JSON corpus checking exact `400` vs accepted parsed structs, `offset` 1-based decrement, and `minLon > maxLon` edge cases |
| `availability.py` (`_AvailabilityQueryRequestOptions.parse`, `_AvailabilityExtentRequestOptions.parse`, `_mergeExtents`, `_lineIter` merge loop, `_sortLines`, `_writeFormat{Text,GeoCSV,JSON,Request}`) | `jitter = 1/(2*sr)` continuity rule, `mergegaps` bridging, `merge=overlap|quality|samplerate`, multi-key `orderby` tie-breaking, `limit` slicing, and byte-exact `text` column padding, `GeoCSV 2.0` headers, `json` `version: 1.0`, and `request` window truncation | Stub `DataSegment` / `DataAttributeExtent` / `DataExtent` value objects | `crust-fdsnws` availability engine & formatters: differential output diff across combinations of `merge`, `mergegaps`, `orderby`, `show=latestupdate`, `limit`, and `includerestricted` |
| `fastsds.py` (`SDS.__getMSName`, `SDS.getRawBytes` day loop, `__time2recno` boundary rules) | `{root}/{year}/{net}/{sta}/{cha}.D/{net}.{sta}.{loc}.{cha}.D.{year}.{jday}` path rendering (`--` -> `""`), `[start_day - 1 .. end_day]` scan window | None for path/day enumeration; `crust-mseed` test fixtures for byte-range record boundaries | `crust-fdsnws` archive path & byte-range seeker (cross-checked against `plugins/crustarc` SDS layout and `rust/oracles/mseed-oracle`) |
| `fdsnws.py` (`Access.__matchTime`, `__matchEmail`, `__matchAttribute`, `Access.authorize`), `authresource.py` (`userid` SHA-256 truncation), `jwt.py` (`email` -> `mail` normalization) | `mail:` prefix strip, `@domain` suffix match, case-insensitive email/group compare, hierarchical `(net)` -> `(net, sta)` -> `(net, sta, loc, cha)` lookup | Plain timestamp ints for `t1`/`t2`/`accessStart`/`accessEnd` | Planned `crates/crust-auth` (`ScopeFilter`, Digest `HA1` MD5/SHA-256, EIDA HMAC token round-trip, JWT claim validation) |
| `http.py` (`HTTP.renderErrorPage` template, `WADLFilter` XML param filtering) | Exact 5-block `text/plain` error formatting (`Error <CODE>: ...`, `Usage details...`, `Request:`, `Request Submitted:`, `Service Version:`) and `Site.setAllowOrigin` CORS origin/`Vary: Origin` rules | Minimal mock request object | `crust-fdsnws` error responder & CORS middleware unit/differential checks |

### Tier 2: Twisted & SeisComP-C++-SWIG-Coupled Units — Black-Box HTTP Contract Replay & E2E Oracles

Direct `rust-anything` PyO3/unit recording is **infeasible** for units bound to `twisted.internet.reactor`, `twisted.web.server.Site`, `IPushProducer`, `deferToThread`, `seiscomp.datamodel` C++ SWIG pointers, `seiscomp.io.DatabaseInterface`, `seiscomp.io.Exporter`, and `seiscomp.io.RecordStream`. These units require black-box HTTP contract replay and ecosystem E2E verification (`rust/e2e`):

- **Coupled Units Covered:** `fdsnws.py` (`FDSNWS`, `UserDB`, `DataAvailabilityCache`, inventory filter/obfuscation), `http.py` (`Site`, `DirectoryResource`, `ListingResource`), `dataselect.py` (`_MyRecordStream`, `_WaveformProducer`, `FDSNDataSelect*`), `station.py` (`_processRequestExp`, `_processRequestText`, `FDSNStation`), `event.py` (`_findEvents`, `_processRequestExp`, `_processRequestText`, `FDSNEvent`), `availability.py` (`_lineIter` SQL + `FDSNAvailability*`), `jwt.py` (`_CredentialFactory` / `HTTPAuthSessionWrapper`), `authresource.py`, `utils.py` (`Sink`, `writeTS*`, `onFinish`, `accessLog`), `reqtrack.py`, `reqlog.py`, `initd.py`.
- **Authoritative Black-Box Oracles:**
  1. **Upstream SeisComP HTTP Golden Suite Replay (`reference/seiscomp-main/apps/fdsnws/test/`):**
     - Port the test matrices and golden fixtures from `test/data/{seiscomp.sqlite3,fdsnws.htpasswd,sds/*,post/*,results/*}` into `crust-fdsnws` integration / `rust/e2e` tests:
       - `test-static.py` -> `/version`, `/application.wadl` (with WADL filter checks), `/catalogs`, `/contributors`, builder HTML routes, directory listings.
       - `test-station.py`, `test-station-conditional.py`, `test-station-precision.py` -> all 4 `level`s, radial/bbox/epoch queries, POST batch queries, `If-Modified-Since` `200`/`204`/`304`, `includeavailability=true`, `coordinate_precision` rounding, and StationXML 1.2 / `text` schema equivalence (excluding dropped `format=sc3ml`).
       - `test-dataselect.py` -> unauthenticated `403` on restricted streams, GET/POST miniSEED v2 byte parity, Digest `queryauth`, and `fdsnws://` streaming parity.
       - `test-availability.py` -> all 21 `/extent`, `/extentauth`, `/query`, `/queryauth` cases across `text`, `geocsv`, `json`, `request`, `merge`, `mergegaps`, `orderby`, `limit`, and `includerestricted`.
       - `test-event.py` -> `updatedafter` microsecond boundaries, `magnitudetype` derived-origin queries, dateline-crossing bbox, radial queries, `limit`/`offset`, `orderby`, QuakeML 1.2 (`xml`/`qml`), and `text` output (excluding dropped `sc3ml`/`qml-rt`).
  2. **Ecosystem Client & Live Stitching E2E (`rust/e2e`):**
     - **ObsPy (`obspy.clients.fdsn.Client` & `WADLParser`):** verify `Client(base_url)` initialization (strict `http://wadl.dev.java.net/2009/02` XML validation, `<doc>` tags on every `<param>`, `xsd:string` IDs), `get_waveforms`, `get_stations(..., level="response")`, `get_events`, HTTP Digest, JWT Bearer, and `set_eida_token()` against stateless HMAC `POST /fdsnws/dataselect/1/auth`.
     - **EIDA `fdsnws_scripts` (`fdsnws_fetch`, `fdsnavail`, `fdsnws2sds`):** verify bulk `text/plain` POST bodies (`--` empty loc), `204`/`404` `nodata`, `/auth` -> `/queryauth` Digest flow, and `/fdsnws/availability/1/{query,extent}` (`request` & `json`).
     - **Hot-Cold Stitching & Wire Replay (`seedcrust` + `crustarc` + `crust-recordstream`):** run live `seedcrust` + `crustarc` + `crust-fdsnws` over `ring.bin`/`shm://`/`slink://` + SDS archive, verifying seamless cold-to-hot `fdsnws-dataselect` boundary joins with zero duplicate `(source_id, start_time_ns, sample_count, format_version)` records (archival wins), `413` max-response enforcement (`512 MiB`), `503` + `Retry-After` concurrency throttling (`32` streams), and `application/vnd.fdsn.mseed3` (`format=miniseed3`) validity via `crust-mseed`.

---

## 6. Actionable Implications for Downstream Porting

1. **Zero direct PyO3 bridge deployment in production:** Because `crust-fdsnws` is a pure-Rust (`#![forbid(unsafe_code)]` where applicable, zero Python runtime) multi-core `axum` + `tokio` plugin, `rust-anything` PyO3 bridging is strictly a **development-time differential oracle technique** for Tier 1 pure logic — not a runtime dependency.
2. **Prioritize pure-logic oracle coverage on `request.py` and `availability.py`:** Those two modules hold the subtler spec edge cases (dateline crossing, pole clamping, `--` empty location, `jitter = 1/(2*sr)` segment merging, `GeoCSV 2.0` formatting, 1-based `offset` pagination) despite `rust-anything` reporting `bridgeable: 0`.
3. **Track the two `fit=unknown` SDK/crate items explicitly:**
   - Resolve `crust-inventory` response-level / `restrictedStatus` metadata strategy (`kroniz-utab/crustcomp#22`) before Wave 3 (`fdsnws-station` `level=response`).
   - Include pure-Rust `md-5` alongside `ring 0.17` when extracting `crates/crust-auth` so RFC 7616/2617 `algorithm=MD5` HTTP Digest clients remain supported without `unsafe`.
