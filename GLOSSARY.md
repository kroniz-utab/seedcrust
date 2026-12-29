# SeedCrust

SeedCrust is a multi-plugin CrustComP Marketplace providing real-time seismic waveform acquisition, archiving, and latency monitoring across legacy and modern SeedLink and miniSEED protocols.

## Language

### Platform & Packaging (Inherited from CrustComP)

**Plugin**:
An independently installable, out-of-process service or CLI binary managed under `$CRUSTCOMP_ROOT/plugins/<name>/` with a `plugin.toml` manifest (`seedcrust`, `crustarc`, `crust-watcher`).
_Avoid_: Module, addon, extension

**Driver**:
An internal acquisition protocol or waveform ingestion backend compiled inside `seedcrust` (such as `chain`, `mseedscan`, `mseedfifo`).
_Avoid_: Plugin (reserved for installable units), seedlink plugin, adapter

**Marketplace**:
A registered catalog repository (`marketplace.toml`) publishing one or more Plugins and optional Bundles for selective installation.
_Avoid_: Store, repo, feed

**Bundle**:
A curated group of Plugins installed together for a role (such as `acquisition` grouping `seedcrust`, `crustarc`, and `crust-watcher`).
_Avoid_: Profile (reserved for Binding Profile), suite, package group

**Supervisor**:
The CrustComP `crustcompd` daemon that starts enabled Plugins in dependency order, monitors health, and restarts crashed processes.
_Avoid_: Init script, kernel, watchdog

**Inventory**:
Station, channel, epoch, and instrument-response metadata maintained by CrustComP and shared read-only with Plugins.
_Avoid_: Metadata DB, station list

**Station Binding**:
Per-station configuration overrides linking a seismic station (`NET_STA`) to one or more Plugins.
_Avoid_: Key file, station config

**Binding Profile**:
A reusable named set of Plugin parameters shared across multiple stations.
_Avoid_: Bundle (reserved for Plugin install groups), template

**Scope**:
A station-visibility filter rule (network, station, wildcard, or tag) enforced by serving and monitoring Plugins to restrict visible stations.
_Avoid_: Tenant, view, ACL

### Waveform & Stream Identity

**SourceId**:
The canonical identifier for a seismic data stream, representing network, station, location, band, source, and subsource across FDSN URNs (`FDSN:NN_SSSSS_LL_B_S_SS`) and legacy SEED (`NET.STA.LOC.CHA`) forms.
_Avoid_: Stream key, channel ID, NSLC string

**NsTime**:
A leap-second-aware UTC instant measured in signed nanoseconds since the Unix epoch.
_Avoid_: Epoch millis, hptime, raw timestamp

**Sequence**:
A monotonic 64-bit packet position in the acquisition Ringbuffer, exposed verbatim in SeedLink v4 and masked to 24-bit wrapping uppercase hex in SeedLink v3.
_Avoid_: Offset, packet ID, cursor

### Acquisition & Archiving

**Ringbuffer**:
The unified persistent circular packet store maintained by `seedcrust` to serve real-time streaming, `FETCH`, and `TIME` recovery across restarts: a directory of Segments holding one global log.
_Avoid_: Segment store, filebase, queue

**Segment**:
One fixed-size file (`<first_seq:016x>.seg`) of the Ringbuffer, appended until full and then sealed. The oldest Segment is deleted whole when the size budget is exceeded, so eviction, restart cost and index RAM scale with Segments and streams, not packets.
_Avoid_: Chunk, block, shard, ring file

**Legacy Shim**:
The opt-in `fd 63` child-process Driver inside `seedcrust` that ingests pre-formatted miniSEED and log packets from legacy SeisComP external plugins.
_Avoid_: Legacy plugin, pipe bridge

**Archive Layout**:
The directory and filename scheme (`SDS`, `BUD`, `DLOG`, or custom format template) used by `crustarc` to persist waveform records on disk.
_Avoid_: Folder schema, storage format

**State File**:
The atomically persisted per-stream Sequence checkpoint file (`#V2` or legacy format) enabling gap-free restart and backfill recovery.
_Avoid_: Bookmark, offset file

**Overlap Filter**:
The out-of-order record check (`-Fi` / `-Fc`) that suppresses duplicate or older waveform records within a configurable overlap window.
_Avoid_: Dedup cache, time gate

**RecordStream**:
The transport-transparent waveform consumer abstraction (the `crust-recordstream` crate) supporting local zero-copy `shm://` (with automatic SeedLink backfill on `OverrunGap`), remote `slink://` / `slinks://`, and `auto` local-first fallback across co-located and processing-only nodes.
_Avoid_: Waveform client, data pipe, stream adapter

**Retention**:
The number of full UTC days before today that `crustarc` keeps in an archive, judged by the date in each file name; 0 keeps everything, otherwise at least 2.
_Avoid_: TTL, expiry window, keep time

**Purge Sweep**:
The paced `crustarc` pass that deletes files older than the Retention, once per UTC day at 00:00 UTC and on startup and reload.
_Avoid_: Cleanup job, cron purge, garbage collection

### Monitoring & Latency

**Data Latency**:
Elapsed wall-clock time since the timestamp of the newest waveform sample observed on a stream (`now - last_data`).
_Avoid_: Total lag, sample age

**Feed Latency**:
Elapsed wall-clock time since the most recent packet arrived from the upstream feed for a stream (`now - last_feed`).
_Avoid_: Network lag, receive delay

**Diff Latency**:
The offset between packet arrival time and the newest sample timestamp (`last_feed - last_data`), capturing digitizer buffering and telemetry transit delay.
_Avoid_: Clock drift, transport offset

**Station Rollup**:
The aggregated health status of a station derived from its monitored streams using channel-band priority and worst-channel semantics.
_Avoid_: Station ping, heartbeat summary

**Station Downtime**:
An interval in which at least one channel expected by Inventory exceeds the station's maximum permitted Data Latency. A station is `down` when every expected channel exceeds the threshold and `degraded` when only a subset exceeds it.

**Archive Gap**:
An interval of expected waveform coverage absent from the indexed archive when evaluated. Backfill can shorten or remove an Archive Gap.

**Hourly Waveform Availability**:
The share of expected waveform duration covered by indexed data within a UTC hour. For a station, coverage and expected duration are summed across its expected channels.

### FDSN Web Services (`crust-fdsnws`)

**AvailabilityIndexDriver**:
The internal SQL persistence trait behind `crust-fdsnws` (`[index].database_url`) indexing `archive_files`, `sections` (with sparse `timeindex_blob`), and `spans` across SQLite WAL, PostgreSQL, and MySQL/MariaDB.
_Avoid_: scardac DB, extent cache DB

**EventDriver**:
The internal async catalog query trait behind `fdsnws-event` (`SqlEventDriver` in `v0.1.0`), designed so a future `crust-bus` IPC backend can swap in without configuration changes.
_Avoid_: Event repository, catalog service

**StationCache**:
The two-tier `rkyv` cache (`var/cache/crust-fdsnws/station-cache.rkyv`) combining Tier 1 channel/station filter metadata with a Tier 2 SHA-256 content-addressed StationXML 1.2 `<Response>` XML pool.
_Avoid_: Inventory mirror, XML DOM cache

**Span Snapshot**:
The bounded in-memory copy of the `AvailabilityIndexDriver` `spans` that answers `fdsnws-availability` and station availability joins; always on for SQLite, opt-in for PostgreSQL and MySQL/MariaDB, and never used by `fdsnws-dataselect`.
_Avoid_: Availability cache, extent cache, DA cache

**Hot-Cold Stitching**:
Seamless boundary joining in `fdsnws-dataselect` between archived miniSEED records indexed by `AvailabilityIndexDriver` and recent live packets from `seedcrust` via `RecordStream` (`slink://`/`slinks://`/`shm://`), deduplicating overlaps in favor of archival records.
_Avoid_: Live splicing, dual-read hack

**EIDA Auth Bridge**:
The opt-in stateless `POST /fdsnws/dataselect/1/auth` endpoint issuing HMAC-derived short-lived Digest credentials via the `crust-auth` crate for ObsPy `set_eida_token()` compatibility.
_Avoid_: GPG session store, token DB

**WADL**:
The XML service descriptor (`application.wadl` under namespace `http://wadl.dev.java.net/2009/02`) dynamically rendered by `crust-fdsnws` with `<doc>` tags and accurate `xsd:*` types for `ObsPy` `WADLParser` and `Pyrocko`.
_Avoid_: Static XML template, schema stub

**Bundle (`webservices` / `full`)**:
Named Marketplace install groups in `marketplace.toml`: `webservices` containing `crust-fdsnws` standalone, and `full` grouping `seedcrust`, `crustarc`, `crust-watcher`, and `crust-fdsnws`.
_Avoid_: Suite, plugin pack
