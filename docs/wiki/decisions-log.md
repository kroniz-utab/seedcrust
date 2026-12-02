# Decisions Log

Dated record of engineering governance, CI/PR, and architecture decisions for `seedcrust`.

---

## 2026-11-25

### 1. GitGuardian PR Check Resolution (`seedcrust@836ef62`)
- **Context:** PR `#22` and PR `#23` were blocked on GitGuardian Security Checks prior to `seedcrust@836ef62`.
- **Outcome:** On 2026-11-25, following the fix landed on `seedcrust@836ef62`, both PR `#22` and PR `#23` passed GitGuardian Security Checks.

### 2. Closure of PR `#23` (`development -> stable`)
- **Decision:** On 2026-11-25, PR `#23` (`development -> stable`) was closed without merge because repository policy permits promotions to `stable` only from `nightly`.
- **Status:** PR `#22` remained open as of 2026-11-25.

### 3. Benchmark Findings Ticket Structure (`#24`–`#29`)
- **Decision:** On 2026-11-25 (Wayfinder/Grilling review), `#24` and `#25`–`#29` were confirmed as the canonical engineering tickets for the Tohoku 2011 benchmark findings (`crustcomp-bench@9dea782`).
- **Condition:** Tickets `#24`–`#29` will be revised or split only if root-cause diagnosis reveals missed or misdiagnosed causes.

### 4. Documentation Layout (`docs/wiki/` and `docs/research/`)
- **Decision:** On 2026-11-25, the repository standardized on `docs/wiki/` for the Chief-of-Staff progress wiki (dated history, decisions, subsystem audits) and `docs/research/` for primary-source technical research notes.

### 5. Cross-Repository Fix Scope (`seedcrust` vs `kroniz-utab/crustcomp`)
- **Decision:** On 2026-11-25, code fixes for `#24`–`#29` were scoped to `seedcrust` first.
- **Escalation Path:** If diagnosis reveals requirements for `crustcomp` SDK or supervisor changes, separate GitHub issues will be filed in `kroniz-utab/crustcomp`.

### 6. Durability vs. Performance Policy (Q6 — Updated 2026-11-25)
- **Decision:** On 2026-11-25, durability was prioritized over raw throughput, refined by empirical storage probes (`C1a`, `C2a`, `C2-dirty100/1000/2000`, `B1`–`B3`, `T1a`, `T2`):
  - Process-crash and graceful-shutdown durability guarantees remain intact.
  - `crustarc.state` must be written strictly after synced archive writes (`DEFAULT_STATE_INTERVAL = 2000`, `sync_interval_secs = 10`, `idle_flush_secs = 2`, two-phase write-before-sync for `jbd2` coalescing, `biased;` shutdown branch, and graceful error-exit shutdown).
  - Periodic background ticks must avoid blocking `msync(MS_SYNC)` (which triggers 2.66x large-folio write amplification and `3,201 ms` `ring.write()` stalls) and redundant `fdatasync` calls; note that `msync(MS_ASYNC)` is a kernel no-op on Linux >= 2.6.19, so `msync(MS_SYNC)` + `FLAG_CLEAN` is reserved for `graceful_shutdown()`.

### 7. Implementation Branch (`fix/test-bench-findings`)
- **Decision:** On 2026-11-25, all fixes for `#24`–`#29` were designated to be developed on branch `fix/test-bench-findings` branched off `development` (`seedcrust@836ef62`).

### 8. Cross-Repository Escalation to `kroniz-utab/crustcomp` (Q7 — 2026-11-25)
- **Decision:** On 2026-11-25, following root-cause reanalysis across `crustcomp-bench@9dea782`, `seedcrust@836ef62`, and `crustcomp@448b51c`, the three `crustcomp`-side root causes were escalated to https://github.com/kroniz-utab/crustcomp/issues/15:
  1. Disk-backed `var/run/seedcrust-waveforms.shm` write amplification (`58-66 MiB`, 45-62% of total Write I/O) and `3,201 ms` SSD writeback storms (`crates/crust-ipc/src/shm.rs:167-180, 193-241`).
  2. Zero-slack `OverrunGap` cursor reset (`self.next_seq = head - cap` at `crates/crust-ipc/src/shm.rs:355-361`).
  3. Hardcoded `STOP_GRACE_TIMEOUT = 3s` (`bins/crustcomp/src/cmd_supervisor.rs:32, 1523-1549`) causing `SIGKILL` tail loss under SSD contention.

### 9. Observability & Tracing Policy for `#29` (Q8 — 2026-11-25)
- **Decision:** On 2026-11-25, `tracing_subscriber` initialization across `plugins/crustarc`, `plugins/seedcrust`, and `plugins/crust-watcher` was locked with the following constraints:
  - Must return `Result` / handle errors without `.unwrap()` or `.expect()` because `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]` is enforced in all plugin crates.
  - Route subscriber output to `stderr` (daemon JSON mode vs. standalone CLI human-readable mode) to keep `stdout` clean for CLI flags such as `crustarc -V`.
  - Instrument `run_overrun_backfill` (`crates/crust-recordstream/src/client.rs:461-539`), fix `crustarc -p` (`debug!` level mismatch), and wire `ArchiverRunConfig::verbose` (`-v` / `-vv`).

### 10. Implementation & Verification Checkpoint (`fix/test-bench-findings`, 2026-11-25)
- **Workspace test suite:** Full workspace test suite passed on `fix/test-bench-findings` following implementation and code-review Must-Fix remediation (`MF1`–`MF4`).
- **Rebuilt release artifacts (`marketplace.toml` / `dist/*.tar.zst`):**
  - `seedcrust` (`dist/seedcrust-0.1.0.tar.zst`): `sha256 = "a0f98748f622dcedc82a40fd7146cc73f395528dc75f85c8f68fe4868e5fe362"` (`a0f9874...`)
  - `crustarc` (`dist/crustarc-0.1.0.tar.zst`): `sha256 = "d4657946f6d68986a9b2a69a3b7a899466db37f839c6ae1953087d59a03f2f01"` (`d465794...`)
  - `crust-watcher` (`dist/crust-watcher-0.1.0.tar.zst`): `sha256 = "24ab0a3a08cb62082d592f80ef05c58cb4decdb0d8819d2b708e0be508d5a557"` (`24ab0a3...`)
- **Post-packaging verification:** `supervisor_e2e` passed against the rebuilt `dist/*.tar.zst` packages.

---

## 2026-11-26

### 11. Worktree Isolation & Post-Fix Benchmark Reanalysis (`fix/IO-disk-improvement`, 2026-11-26)
- **Context:** On 2026-11-26, analysis of the 12 post-fix `crustcomp-bench@9dea782` campaigns and `/home/utabdev/seis-project/reports/crustcomp-seedcrust-report-en.docx` revealed persistent `5.7x–11.3x` disk Write I/O amplification (`61.8–143.6 MiB` vs SeisComP `8.5–14.6 MiB`) and 5 `FAIL_INTEGRITY` stress trials out of 144 (`200`, `6700`, `5800`, `11400`, `200` archived records — all halted on `state_interval = 100` multiples).
- **Decisions (2026-11-26, branch `fix/IO-disk-improvement` off `seedcrust@1fbdecf` in isolated worktree `/home/utabdev/.t3/worktrees/seedcrust/fix-IO-disk-improvement`):**
  1. **Wire `CrustRoot::shm_dir()` / `ensure_shm_dir()` (`crustcomp@edc0549`) across all 3 plugins (`seedcrust`, `crustarc`, `crust-watcher`):** Eliminate `17–68 MiB` of disk-backed `var/run/seedcrust-waveforms.shm` writebacks and the `128m` VM writeback cliff while preserving deprecation-logged fallback if a legacy `var/run/seedcrust-waveforms.shm` file is explicitly present.
  2. **Introduce `SyncMode::Periodic` (default), `Strict`, and `Buffered` in `crustarc`:** Decouple `state_interval` buffer flushing (`flush_buffers()` to OS page cache with zero `fdatasync`) from `sync_interval_secs` / `idle_flush_secs` / shutdown `sync_data()` + `state_file` persistence. Preserves the 2026-11-25 strict state-after-sync durability guarantee (`crustarc.state` never advances ahead of synced archive writes) even when benchmark/user configs specify `state_interval = 100`.
  3. **3-phase `sync_file_range(SYNC_FILE_RANGE_WRITE)` flush in `crustarc`:** Dispatch Linux page writeback across all dirty FDs and archive targets in parallel prior to sequential `sync_data()` calls, cutting 120-FD sync latency from `1.124s` to `0.100s` (and `13.511s` -> `0.066s` on `state_interval = 100` vs `Periodic`) on the host `MidasForce SSD`.
  4. **Wire `ShmRingReader::with_overrun_headroom` (`crustcomp@71d6f56`) in `crust-recordstream`:** Auto-configure `(slot_count / 4).min(256)` headroom on rings `>= 16` slots (`0` on smaller rings unless `shm_overrun_headroom` is explicitly set) and prune stale `lookahead` entries after backfill completion.
  5. **Scope `RingBuffer::graceful_shutdown()` range and skip no-op Linux `msync(MS_ASYNC)` periodic `ring.write()` lock task.**
- **Companion benchmark note:** Re-running full Docker `crustcomp-shm` campaigns in `/home/utabdev/seis-project/crustcomp-bench` requires clearing the explicit `shm_path = "var/run/seedcrust-waveforms.shm"` in `bench/build/configs.py` and adjusting `bench/runner/orchestrator.py:292` readiness checks for `/dev/shm`.

### 12. `crust-fdsnws` Wayfinder Charting and Scope (`seedcrust@1fbdecf`, `crustcomp@398d39c`)
- Context: Charted the design effort for an FDSN web services Plugin replacing SeisComP `fdsnws` on CrustComP before any implementation tickets are opened.
- Plugin identity and packaging: Named `crust-fdsnws` inside `kroniz-utab/seedcrust` (`plugins/crust-fdsnws`), targeting `seedcrust v0.1.2`, with `dependencies = []` and packaged under a dedicated `webservices` Bundle in `marketplace.toml` (keeping `acquisition` limited to `seedcrust`, `crustarc`, and `crust-watcher`).
- Working branch: `feature/crust-fdsnws` (branched from `development` at `seedcrust@1fbdecf`).
- Service scope: Full FDSN v1.x compliance across `fdsnws-dataselect` v1.1, `fdsnws-station` v1.1 (supporting all four levels including `level=response` from `$CRUSTCOMP_ROOT/etc/inventory/`), `fdsnws-availability` v1.0, and `fdsnws-event` v1.2 (behind an internal `EventDriver` trait backed by an embedded SQLite + QuakeML 1.2 catalog in `v0.1.2`).
- Core architecture decisions:
  - Embedded SQLite WAL availability and byte-offset index (`var/data/crust-fdsnws/availability.db`) owned by `crust-fdsnws`, eliminating external `scardac` and MySQL/PostgreSQL dependencies, with optional hot and cold stitching against `seedcrust` (`ring.bin` or `slink://`).
  - Default bind address `127.0.0.1:8080` with opt-in direct HTTPS (`rustls` TLS + HTTP/2), explicit `public_base_url`, and trusted reverse-proxy headers.
  - Dual authentication (`RFC 7616/2617` HTTP Digest + FDSN WG3 JWT Bearer) plus an opt-in stateless HMAC EIDA `POST /fdsnws/dataselect/1/auth` bridge for ObsPy `set_eida_token()`, enforced with CrustComP `ScopeFilter`.
  - Standard FDSN output formats only (StationXML 1.2, QuakeML 1.2, text, GeoCSV, JSON, plus opt-in GeoJSON and miniSEED 3 `application/vnd.fdsn.mseed3`), optional `/fdsnws/ext/availability/1/*` alias, and no legacy SCML (`format=sc3ml`) output.
- References:
  - Primary-source baseline: [2026-11-26-fdsn-webservices-spec-and-architecture.md](../research/2026-11-26-fdsn-webservices-spec-and-architecture.md)
  - Upstream contract tracking on `kroniz-utab/crustcomp`: [feat(sdk,inventory): define cross-plugin event/catalog contract and optional full StationXML response metadata for FDSN services](https://github.com/kroniz-utab/crustcomp/issues/22)
  - Design map on `kroniz-utab/seedcrust`: [Wayfinder: crust-fdsnws (FDSN Web Services Plugin for CrustComP)](https://github.com/kroniz-utab/seedcrust/issues/32)

### 13. Branch Hygiene and `crust-fdsnws` Crate/Config Scope (2026-11-26)
- Branch hygiene rule: On 2026-11-26, standing workflow policy was updated to never push throwaway `research/*` branches to GitHub; all research notes are stored under `docs/research/` on the active feature branch (`feature/crust-fdsnws`). Taken down from `origin`: `research/fdsnws-archive-ringbuffer`, `research/fdsnws-stationxml-response`, and merged `fix/test-bench-findings`.
- Settled decisions from [Decide: Workspace crate extraction, crust-fdsnws TOML config schema, and webservices Bundle](https://github.com/kroniz-utab/seedcrust/issues/35):
  - Extract shared `#![forbid(unsafe_code)]` `crates/crust-auth` from `plugins/seedcrust/src/auth.rs` (adding HTTP Digest `HA1` support) for reuse by `seedcrust` and `crust-fdsnws`; keep `ArchiveDataStream` in `plugins/crustarc` while sharing the `[[archives]]` TOML structure; keep FDSN query/POST/error/XML modules internal inside `plugins/crust-fdsnws`.
  - Set `plugins/crust-fdsnws/plugin.toml` to `dependencies = []`, `provides = ["fdsnws"]`, `consumes = ["waveform-shm", "seedlink-server"]`, and bump workspace `Cargo.toml` version to `0.1.2` for `v0.1.2`.
  - Lock `plugins/crust-fdsnws/defaults.toml` top-level sections (`[logging]`, `[http]`, `[tls]`, `[services]`, `[[archives]]`, `[index]`, `[realtime]`, `[inventory]`, `[events]`, `[auth]`, `[limits]`, `[metrics]`) consistent with existing Plugins.
  - Run `[http]` (`127.0.0.1:8080`, `enabled = true`) and `[tls]` (`127.0.0.1:8443`, `enabled = false`, `http2 = true`) independently; enforce `public_base_url` > trusted proxy headers (`trust_proxy_headers` + `trusted_proxies`) > listener `Host` for WADL/builder/error URLs.
  - Keep `acquisition`, add `webservices = ["crust-fdsnws"]`, and add `full = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"]` in `marketplace.toml`.

### 14. DataSelect, Availability, and Pluggable SQL Index Scope (2026-11-26)
- Settled decisions from [Decide: fdsnws-dataselect and fdsnws-availability indexing, hot-cold stitching, and streaming rules](https://github.com/kroniz-utab/seedcrust/issues/36):
  - Pluggable SQL availability index: Define an internal `AvailabilityIndexDriver` configured via `[index].database_url`, defaulting to `sqlite://var/data/crust-fdsnws/availability.db` (SQLite WAL) and supporting external PostgreSQL (`postgres://`, `postgresql://`) and MariaDB/MySQL (`mysql://`, `mariadb://`) via pure-Rust `sqlx` (`tls-rustls`) over the normalized three-table schema (`archive_files`, `sections`, `spans`). Startup reconciliation runs non-blocking in the background using `(size_bytes, mtime_ns, inode)` append-only fast paths, `notify` watches, and a 60s sweep. The same configurable `database_url` pattern applies to `fdsnws-event`.
  - Hot and cold stitching: Default to on-demand SeedLink `TIME` queries via `crust-recordstream` (`slink://`/`slinks://`) when `endtime` exceeds archived `spans.end_ns`, with opt-in `[realtime].hot_cache_secs > 0` (`source = "auto"` over `shm://` with `OverrunGap` backfill). Overlap deduplication keys on `(source_id, start_time_ns, sample_count, format_version)` with archival records winning; `realtime_gap_secs` defaults to `0`.
  - `fdsnws-availability` v1.0: Full parity across `/query`, `/queryauth`, `/extent`, and `/extentauth` (`merge`, `mergegaps`, `orderby`, `limit`, `show=latestupdate`, `includerestricted`, and formats `text`, `geocsv`, `json`, `request`) plus `/fdsnws/ext/availability/1/*` alias enabled by default.
  - `fdsnws-dataselect` v1.1: Whole archival miniSEED v2 by default (`repack_to_v2_records` for v3 sources), opt-in miniSEED v3 (`format=miniseed3`/`Accept: application/vnd.fdsn.mseed3`), native `quality`/`minimumlength`/`longestonly` index pruning, `text/plain` POST batch rules, and `[limits]` (`512 MiB` max response with `413`, `10_000` POST lines, `2 MiB` POST body, `64 KiB` chunk buffer, and `32` concurrent streams with `503` + `Retry-After`).

### 15. Settled `crust-fdsnws` Design (`#37`–`#40`) and `SeisComP/main@v7` Reference Alignment (2026-11-26)
- Reference alignment: On 2026-11-26, the read-only reference checkout `reference/seiscomp-main` was switched to `SeisComP/main` branch `v7` (`44d0fb3`, `2026-11-19`) and re-analyzed with `rust-anything 3.3.0`, confirming identical FDSN contract semantics against `main` (`64a4b34`) with only `Time.GMT()` and `loadDataExtents()` internal API deltas.
- Settled `#37` (`fdsnws-station`): Two-tier `StationCache` (`var/cache/crust-fdsnws/station-cache.rkyv`: Tier 1 filter metadata + Tier 2 SHA-256 content-addressed `<Response>` XML pool) swapped atomically via `ArcSwap` on startup, `on_reload`, and debounced `notify` watches on `$CRUSTCOMP_ROOT/etc/inventory/`; bounding box (with antimeridian wrap) and Haversine radial filtering (`400` on mixed/partial), GET-only epoch boundaries, `updatedafter`, `quick-xml` 0.42 O(1)-memory streaming sorted by `(Network, Station, Location, Channel, StartDate)`, spec `ScaleFrequency` `format=text` header, `If-Modified-Since` `304` (with `204` precedence and zero `Content-Type` leak), `includerestricted = false` spec default mirrored in WADL, always-on `ScopeFilter`, and pre-stream SQL `spans` join for `includeavailability`/`matchtimeseries`.
- Settled `#38` (`fdsnws-event`): Internal async `EventDriver` trait (`crust-bus`-ready for `kroniz-utab/crustcomp#22`) implemented in `v0.1.2` by `SqlEventDriver` over `[events].database_url` (default `sqlite://var/data/crust-fdsnws/events.db` WAL, plus `postgres://`/`mysql://`/`mariadb://` via pure-Rust `sqlx` `tls-rustls`) storing indexed summary columns and canonical QuakeML 1.2 `<event>` payloads; watched `[events].quakeml_dir` + `crust-fdsnws event import <path>` CLI upserting by `event/@publicID`; full v1.2 endpoints (`/query`, `/catalogs`, `/contributors`, `/version`, `/application.wadl`), strict `eventid` mutual exclusion (including `eventtype`), 1-based `offset`/`limit`/`orderby` with outer sub-second sort and `i64::MAX`/omitted `LIMIT`, 14-column `format=text`, opt-in `format=geojson`, and no `sc3ml`/`qml-rt`.
- Settled `#39` & `#36` refinements (HTTP, WADL, Auth, UI, E2E): Dynamic ObsPy-hardened `application.wadl` (with `<doc>` on every `<param>`, `xsd:string` IDs, `<resource path="auth">` when EIDA bridge is active); strict 5-section `text/plain` error formatting (`public_base_url` > trusted proxy > `Host`), 2000-byte URI `414`, clean `nodata=204|404` headers, `ETag`/`Last-Modified`, opt-in `gzip`/`zstd`; `quality=B` treated as `D|R|Q|M`, JSON `"version": 1.0` number + clean `#dataset: GeoCSV 2.0`, `/query` span truncation, and optional 6th `END` token in POST lines; `crates/crust-auth` dual RFC 7616 MD5/SHA-256 Digest + JWT/JWKS + stateless HMAC EIDA `/auth` + `ScopeFilter`; embedded zero-CDN builder UI + `/openapi.json` + `/healthz` + opt-in `/metrics`; self-contained Rust golden replay + optional `.venv` `ObsPy`/`fdsnws_fetch` E2E runner.
- Formalized `#40`: Published ADR-0007 through ADR-0011, updated `GLOSSARY.md` and `rust/MAP.md`, and opened `ready-for-agent` Spec and Waves `F1`–`F6` tickets.

### 16. Wave F1 Completion (`crates/crust-auth` + `plugins/crust-fdsnws` Front Door, `#43`)
- Merged Wave F1a (`crates/crust-auth` + `seedcrust` adapter, `e06c0f1`) and Wave F1b (`plugins/crust-fdsnws` front door, `02410be`) and wired end-to-end authentication (`src/auth.rs`, `src/runtime.rs`, `src/server.rs`, `src/config.rs`, `defaults.toml`).
- Verified RFC 7616 MD5 & SHA-256 Digest auth (`*queryauth`/`*extentauth` + `OPTIONS` preflight), JWT/JWKS Bearer auth, and the stateless HMAC EIDA `POST /fdsnws/dataselect/1/auth` bridge alongside `RequestOptions`, 5-section FDSN errors, `application.wadl`, `/openapi.json`, `/healthz`, `/metrics`, and HTTP/1.1 + HTTP/2 TLS listeners.
- Confirmed `Cargo.lock` remains 100% `ring`-backed (`0` `aws-lc` entries) after adding `sqlx` (`sqlite`, `postgres`, `mysql`, `tls-rustls-ring-webpki`) and `notify`; workspace `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` passed cleanly, closing `#43` and dispatching parallel Wave F2 (`#44`) and Wave F5 (`#47`).

### 17. Wave F2 & Wave F5 Completion and Neon Review Remediation (`#44`, `#47`)
- **Wave F2 (`#44`)**: Implemented the pluggable SQL `AvailabilityIndexDriver` (`SqlAvailabilityIndexDriver` across SQLite WAL with dedicated single writer + read-only pool + `PASSIVE` checkpoint, PostgreSQL, and MySQL/MariaDB), incremental archive scanner (`[[archives]]` `sds`/`bud`/`dlog`/`custom`) with stable FNV-1a `root_id`, `(size_bytes, mtime_ns, inode)` skip + append-only fast paths, `truncated_at_eof` handling, sample-rate section splitting, and monotonic sparse `timeindex_blob`, fixed-deadline `notify` + sweep watcher (`spawn_availability_indexer`), and `fdsnws-availability` v1.0 (`/query`, `/queryauth`, `/extent`, `/extentauth`, plus `/fdsnws/ext/availability/1/*`). Remediated all 6 Must-Fix and 6 Should-Fix Gemini 4 Neon review findings (`8d7ddf7` -> `8d56ca7`) and closed `#44`.
- **Wave F5 (`#47`)**: Implemented the async `EventDriver` + `SqlEventDriver` (SQLite WAL/Postgres/MySQL with `utf8mb4_bin` case-sensitive collations), watched `quakeml_dir` + `crust-fdsnws event import <path>` CLI, `fdsnws-event` v1.2 (`/query`, `/catalogs`, `/contributors`), and embedded zero-CDN Builder UI (`/`, `/fdsnws/{service}/1/{,builder,builder/}`). Remediated all 4 Must-Fix and 6 Should-Fix Gemini 4 Neon review findings (`370b6c9` -> `4604f09`), verified `a64493e` across the full workspace, and closed `#47`.
- **Wave F3/F4 Preparation**: Added shared `ChannelByteStream` / `streaming_body` (`futures-core` `0.3`, `b946bfc`) with `0` `aws-lc` entries and dispatched parallel Wave F3 (`#45`) and Wave F4 (`#46`) implementation delegates.

### 18. Wave F3 & Wave F4 Completion and Neon Review Remediation (`#45`, `#46`)
- **Wave F3 (`#45`)**: Implemented `fdsnws-dataselect` v1.1 (`src/dataselect/{mod,handler,range_planner,hot_tail,mseed3,stitch}.rs`) with SDS/BUD/DLOG/custom byte-range archive seeks, miniSEED v2 output (`repack_to_v2_records`), opt-in miniSEED3 (`format=miniseed3` / `Accept: application/vnd.fdsn.mseed3`), `quality=B->D|R|Q|M` / `minimumlength` / `longestonly`, `RecordStream` `TIME`/hot-ring stitching, and bounded `64 KiB` streaming chunks (`413` pre-flight caps and `503` + `Retry-After`). Remediated all 8 Spec Must-Fix and 5 Should-Fix Gemini 4 Neon review findings (`e5bd588` -> `909b908`) and merged cleanly at `2472251`.
- **Wave F4 (`#46`)**: Implemented the two-tier `rkyv` `StationCache` (`Tier 1` filter metadata + `Tier 2` SHA-256 content-addressed `<Response>` XML pool, lock-free `ArcSwap`, debounced `notify` + live manifest reload) and O(1)-RAM streaming `fdsnws-station` v1.1 (`src/station/{mod,cache,format,handler,watcher}.rs`, `src/station/parser/{mod,xml_util,stationxml,sc3ml,seed,response_xml}.rs`) supporting StationXML 1.2, SC3ML, Dataless SEED, `text` (`ScaleFrequency`), box/antimeridian/radial/epoch/`updatedafter` filters, POST selection isolation, `includerestricted=false`, and `includeavailability`/`matchtimeseries`. Remediated all 2 Standards Must-Fix, 9 Spec Must-Fix, and 8 Should-Fix Gemini 4 Neon review findings (`d58cff5` -> `4c09539`) and integrated at `451a28d` with combined workspace `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, and `0` `aws-lc` entries passing (`85` tests in `crust-fdsnws`).

### 19. Wave F6 Completion, Packaging `v0.1.2`, Supervisor E2E, and Final Review (`#48`, `#42`, `#32`)
- **Marketplace & Manifests (`v0.1.2`)**: Bumped `plugins/{seedcrust,crustarc,crust-watcher}/plugin.toml` alongside `plugins/crust-fdsnws/plugin.toml` to `0.1.2`; updated `scripts/package-marketplace.sh` (with post-pack Python `tomllib` verification across manifests, SHA-256 digests, and bundle members) and `marketplace.toml` to publish `acquisition`, `webservices`, and `full` Bundles (`dist/{seedcrust,crustarc,crust-watcher,crust-fdsnws}-0.1.2.tar.zst`).
- **Supervisor E2E, `v7` Replay & Runner**: Extracted shared `seedcrust_e2e` Supervisor harness helpers into `rust/e2e/src/lib.rs` (enforcing `#![forbid(unsafe_code)]`, `[lints] workspace = true`, `git worktree list --porcelain` / `SEISCOMP_FDSNWS_TEST_DATA` reference discovery, and bundle-scoped temp marketplaces); added `rust/e2e/tests/fdsnws_supervisor_e2e.rs` covering standalone `webservices` lifecycle (`init`/`marketplace add`/`plugin install`/`enable`/`start`/`reload`/`SetScope`/`[tls]`/`stop`), co-located `full` Bundle `Hot-Cold Stitching` with archival-wins sample verification (`[201..204]` over hot sentinel `[901..904]`), and live `crustcompd`-supervised `SeisComP/main@v7` replay against `reference/seiscomp-main/apps/fdsnws/test/data`; added `scripts/run-fdsnws-e2e.sh` with optional `.venv`/`ObsPy`/`fdsnws_fetch` parity checks.
- **Review & Remediation (`c82a092` -> `d11bb0e` -> `feature/crust-fdsnws`)**: Remediated all initial Gemini 4 Neon findings (`MF-STD-1..3`, `MF-SPEC-1..2`, `SF-STD-1..2`, `SF-SPEC-1..4`) on `t3/wave-f6-marketplace-supervisor-e2e` (`d11bb0e`), then applied Neon's 3 follow-up `scripts/run-fdsnws-e2e.sh` fixes (`MF-STD-3a` `--root "$NODE_ROOT"` stop, `SF-STD-3` debug-first binary lookup, `MF-SPEC-1a` 16-byte `>HHBBBBHHhh` SEED 2.4 FSDH layout) directly during merge integration onto `feature/crust-fdsnws`.
- **Benchmarks (`v0.1.2` `--release`)**: Recorded `crust-fdsnws` stripped binary (`18049456` B, `.tar.zst` `7249191` B), idle `VmRSS` (`15880` KiB), and 8-worker query throughput (`station` `225.4 req/sec`, `availability` `3748.2 req/sec`, `dataselect` `181.8 req/sec`) in `rust/MAP.md`.
