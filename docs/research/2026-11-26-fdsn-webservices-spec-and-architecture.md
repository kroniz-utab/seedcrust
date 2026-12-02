# FDSN web services specifications, compliance, and architecture baseline

Primary-source synthesis anchored to `2026-11-26`, `seedcrust@1fbdecf`, and `crustcomp@398d39c`.

## Official FDSN web service specifications and schemas

All baseline FDSN Web Service specifications published on [https://www.fdsn.org/webservices/](https://www.fdsn.org/webservices/) were finalized on `2019-06-27`. No newer major or minor FDSNWS specifications have been formally published since that release.

| Specification | Current version | Publication date | DOI / primary repository |
| :--- | :--- | :--- | :--- |
| FDSN Web Service Specification Commonalities | v1.2 (previous: v1.2 2019-04-02, v1.1 2013-10-25, v1.0 2013-04-24) | 2019-06-27 | https://doi.org/10.7914/qs23-s694 , https://github.com/FDSN/WebServiceSpecificationCommonalities |
| `fdsnws-station` | v1.1 | 2019-06-27 | https://doi.org/10.7914/8kk4-wr41 , https://github.com/FDSN/fdsnws-station |
| `fdsnws-dataselect` | v1.1 | 2019-06-27 | https://doi.org/10.7914/qfep-3z75 , https://github.com/FDSN/fdsnws-dataselect |
| `fdsnws-event` | v1.2 | 2019-06-27 | https://doi.org/10.7914/ves9-xk66 , https://github.com/FDSN/fdsnws-event |
| `fdsnws-availability` | v1.0 | 2019-06-27 | https://doi.org/10.7914/cdd8-1798 , https://github.com/FDSN/fdsnws-availability |

### Underlying data and metadata schemas

FDSN StationXML v1.2 (`fdsn-station-1.2.xsd`) was released on `2022-02-25` at `https://www.fdsn.org/xml/station/` and `https://github.com/FDSN/StationXML`. It remains backwards compatible with v1.1 parsers (`schemaVersion="1.2"`), while adding the `sourceID` URI attribute on `<Network>`, `<Station>`, and `<Channel>`, `<WaterLevel>` on `<Station>` and `<Channel>`, and transient `<DataAvailability>` (`<Extent>` and `<Span>`).

QuakeML v1.2 remains the official recommendation (since `2013-02-14`, `https://quake.ethz.ch/quakeml/`) targeted by `fdsnws-event` v1.2. QuakeML 2.0 remains unreleased and under development.

FDSN Source Identifiers v1.0 (released September 2020, `https://docs.fdsn.org/projects/source-identifiers/`) standardizes single-string URNs in the form `FDSN:<network>_<station>_<location>_<band>_<source>_<subsource>` (for example, `FDSN:IU_COLA_00_B_H_Z`).

FDSN miniSEED 3 (`https://docs.fdsn.org/projects/miniseed3/`) was adopted as a stable specification in April 2023 (`v3.0-d0` / rev `2023-01-18`, with documentation updates `v3.0-d1` in February 2026 and `v3.0-d2` in April 2026). It defines format version `3` with fixed little-endian headers, nanosecond timestamps, 64-bit float sample rates, variable record lengths, an embedded FDSN Source Identifier, and JSON extra headers in place of binary SEED blockettes.

### Active FDSN Working Group III efforts and informal extensions

`FDSN/Review-New-Auth-Proposal` (`https://github.com/FDSN/Review-New-Auth-Proposal`) documents a Type A proposal submitted by EarthScope and ORFEUS/EIDA for a common JWT Bearer authentication scheme (`Authorization: Bearer <JWT>`) across all FDSN web services, including cross-issuer trust between data centers, while retaining HTTP Digest on `queryauth` for backwards compatibility.

`FDSN/JSON-metadata` (`https://github.com/FDSN/JSON-metadata`) coordinates JSON metadata formats (including `stationxml-to-jsonld` strawmen).

For `fdsnws-dataselect`, `application/vnd.fdsn.mseed` remains the established IANA media type. `application/vnd.fdsn.mseed3` is not yet formally registered in IANA or specified in an updated `fdsnws-dataselect` v1.2 document; `format=miniseed3` (or `mseed3`) and `application/vnd.fdsn.mseed3` remain informal extensions. `fdsnws-dataselect` v1.1 also defines no official `sourceid` query parameter.

## Strict FDSNWS compliance contract

### URI layout and discovery endpoints

Commonalities v1.2 defines the service URI structure:

```text
http(s)://<site>/fdsnws/<service>/<majorversion>/<method>
```

Current specifications use `<majorversion>` = `1`.

Every service must expose `/version` (`text/plain` formatted as `SpecMajor.SpecMinor.Implementation`, for example `1.2.8`) and `/application.wadl` (`application/xml` or `application/vnd.sun.wadl+xml` conforming to namespace `http://wadl.dev.java.net/2009/02`). Service methods are:

1. `fdsnws-dataselect/1/`: `query`, optional `queryauth`, `version`, `application.wadl` (plus non-standard EIDA `auth`).
2. `fdsnws-station/1/`: `query`, `version`, `application.wadl`, and optional `queryauth`.
3. `fdsnws-event/1/`: `query`, `version`, `application.wadl`, optional `catalogs` (`<Catalogs>` XML), and optional `contributors` (`<Contributors>` XML).
4. `fdsnws-availability/1/`: `query`, optional `queryauth`, `extent`, optional `extentauth`, `version`, `application.wadl`.

### HTTP status codes, error format, and headers

Commonalities v1.2 Table 1 defines these status codes:

1. `200 OK`: Query succeeded and response payload follows.
2. `204 No Content`: Valid query matched zero records (default when `nodata` is omitted or `nodata=204`). Must return an empty body.
3. `400 Bad Request`: Malformed syntax, unknown parameter, out-of-range value, or invalid option pair (such as `level=response` with `format=text`).
4. `401 Unauthorized`: Authentication required on `queryauth` or `extentauth` (returns `WWW-Authenticate` challenge).
5. `403 Forbidden`: Authentication failed or caller lacks access to the requested restricted streams.
6. `404 Not Found`: Unknown route, or valid query matching zero records when `nodata=404` is explicitly requested.
7. `413 Request Entity Too Large`: Request body or expected output exceeds configured service limits. The error description must state the applicable limits, and `application.wadl` should document them.
8. `414 Request URI Too Large`: Request URI exceeds the 2000-byte limit specified by Commonalities (including URL encoding).
9. `500 Internal Server Error`: Unhandled server error.
10. `503 Service Temporarily Unavailable`: Service overload, maintenance, or backend outage.

All `4xx` and `5xx` error responses must return `Content-Type: text/plain` using this exact five-line template:

```text
Error <CODE>: <SIMPLE ERROR DESCRIPTION>. <MORE DETAILED ERROR DESCRIPTION>.
Usage details are available from <SERVICE DOCUMENTATION URI>.
Request: <SUBMITTED URL>
Request Submitted: <UTC DATE TIME>
Service version: <3-LEVEL VERSION>
```

Required response `Content-Type` headers by service and format:

1. `fdsnws-dataselect`: `application/vnd.fdsn.mseed` for default `format=miniseed`, typically paired with `Content-Disposition: attachment; filename="<generated>.mseed"`.
2. `fdsnws-station`: `application/xml` (default `format=xml`, StationXML) or `text/plain` (`format=text`).
3. `fdsnws-event`: `application/xml` (default `format=xml`, QuakeML) or `text/plain` (`format=text`). GeoJSON extensions use `application/json` or `application/vnd.geo+json`.
4. `fdsnws-availability`: `text/plain` (`format=text` and `format=request`), `text/csv` or `text/plain` (`format=geocsv`), and `application/json` (`format=json`, matching `fdsnws-availability-1.0.schema.json`).

### GET and POST semantics, aliases, wildcards, and time profile

Official aliases defined in Commonalities and service specs are `starttime`/`start`, `endtime`/`end`, `network`/`net`, `station`/`sta`, `location`/`loc`, `channel`/`cha`, `minlatitude`/`minlat`, `maxlatitude`/`maxlat`, `minlongitude`/`minlon`, `maxlongitude`/`maxlon`, `latitude`/`lat`, `longitude`/`lon`, `minmagnitude`/`minmag`, `maxmagnitude`/`maxmag`, and `magnitudetype`/`magtype`. Other parameters (`format`, `nodata`, `level`, `minimumlength`, `longestonly`, `startbefore`, `startafter`, `endbefore`, `endafter`, `merge`, `mergegaps`, `orderby`, `limit`, `offset`, `includerestricted`, `updatedafter`) have no official short aliases.

Wildcards on `net`, `sta`, `loc`, and `cha` support `*` (zero or more characters), `?` (single character), and comma-separated lists (for example `cha=BH?,LHZ`). Empty SEED location codes (two spaces) are represented as `--` in POST selection lines and accepted in GET queries. Negation prefixes (`-`) are routing extensions, not required by core FDSNWS v1.2.

Timestamps follow the ISO 8601 UTC profile `YYYY-MM-DD[THH:MM:SS[.ssssss]]`. Date-only values default to `T00:00:00` UTC, and trailing `Z` is widely accepted.

HTTP POST on `dataselect`, `station`, and `availability` uses a raw `text/plain` body (not `application/x-www-form-urlencoded`). Global `key=value` lines appear first, followed by whitespace-separated `NET STA LOC CHA START END` lines:

```text
quality=M
minimumlength=0.0
longestonly=FALSE
IU ANMO 00 BHZ 2020-01-01T00:00:00 2020-01-01T01:00:00
IU ANMO -- LHZ 2020-01-01T00:00:00 2020-01-01T01:00:00
```

Blank lines and `#` comments are commonly tolerated in batch request files. In `fdsnws-station`, epoch boundary parameters (`startbefore`, `startafter`, `endbefore`, `endafter`) are HTTP GET only and disallowed inside POST bodies.

### Service-specific rules

1. `fdsnws-dataselect` (v1.1): Standard behavior returns whole archival miniSEED records intersecting `[start, end]` without server-side sample slicing or recompression; clients trim samples locally. Optional filters `quality` (`D`, `R`, `Q`, `M`, `B`), `minimumlength` (float seconds, default `0.0`), and `longestonly` (bool, default `FALSE`) are unimplemented in SeisComP `fdsnws` and permanently retired at EarthScope. Continuous real-time streaming is handled by SeedLink, outside `dataselect`.
2. `fdsnws-station` (v1.1): Supports `level` in `network`, `station` (default), `channel`, and `response`. Supports bounding box and radial (`lat`, `lon`, `minradius`, `maxradius` in decimal degrees) filters, `starttime`/`endtime`, GET-only epoch boundaries, and `updatedafter`. Spec default for `includerestricted` is `FALSE`, though operators may configure `TRUE` for metadata visibility if documented in WADL. `includeavailability` and `matchtimeseries` are optional (deprecated/retired at EarthScope in favor of `fdsnws-availability`). `level=response` with `format=text` must return HTTP `400`. Exact `format=text` header rows are:
   - `level=network`: `#Network|Description|StartTime|EndTime|TotalStations`
   - `level=station`: `#Network|Station|Latitude|Longitude|Elevation|SiteName|StartTime|EndTime`
   - `level=channel`: `#Network|Station|Location|Channel|Latitude|Longitude|Elevation|Depth|Azimuth|Dip|SensorDescription|Scale|ScaleFrequency|ScaleUnits|SampleRate|StartTime|EndTime`
3. `fdsnws-event` (v1.2): Filters by `eventid`, `catalog`, `contributor`, `eventtype`, `mindepth`/`maxdepth` (km), `minmagnitude`/`maxmagnitude`/`magnitudetype`, `updatedafter`, and box/radial coordinates. Detail flags `includeallorigins`, `includeallmagnitudes`, and `includearrivals` default to `FALSE`. Pagination uses `limit` and 1-based `offset` (first event is `1`), sorted by `orderby` (`time` desc default, `time-asc`, `magnitude` desc, `magnitude-asc`). `format=text` ignores `includeall*` flags and uses header `#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType`.
4. `fdsnws-availability` (v1.0): Exposes `/query` and `/queryauth` (full contiguous timespan listings) alongside `/extent` and `/extentauth` (earliest-to-latest summary per stream with `Updated`, `TimeSpans`, and `Restriction` as `OPEN`, `RESTRICTED`, or `PARTIAL`). `merge` accepts comma-separated `samplerate` (merges across sample rates and omits the `SampleRate` column/field), `quality` (merges across quality codes and omits the `Quality` column/field), and `overlap` (applies to `query`/`queryauth` only, not `extent`/`extentauth`). `mergegaps` (float >= `0.0` seconds) bridges gaps at or below the threshold. `orderby` supports `nslc_time_quality_samplerate` (default), `latestupdate`, `latestupdate_desc`, `timespancount`, and `timespancount_desc`. `show=latestupdate` appends `Updated` on `/query`. Output schemas are:
   - `format=text` (default): whitespace-aligned columns (`#Network Station Location Channel Quality SampleRate Earliest Latest` for `/query`, or with `Updated TimeSpans Restriction` for `/extent`).
   - `format=geocsv`: `#format: geocsv.1.0` and `#delimiter: |` followed by pipe-delimited rows.
   - `format=json`: follows `fdsnws-availability-1.0.schema.json` (`created`, `version: "1.0"`, `datasources` array).
   - `format=request`: omits any `#` header line and outputs raw `NET STA LOC CHA START END` lines for direct submission to `fdsnws-dataselect` POST.

## SeisComP fdsnws, modern implementations, and client expectations

### SeisComP fdsnws strengths and bottlenecks

Based on SeisComP documentation (`https://www.seiscomp.de/doc/apps/fdsnws.html`, `https://www.seiscomp.de/doc/apps/scardac.html`, and local `doc/base/tutorials/servefdsnws.rst`):

Strengths include unified access to inventory, strictly read-only event database queries, and pluggable `RecordStream` backends (`sdsarchive`, `slink`, `balanced`, `arclink`, CAPS), built-in URL builder web UI pages, and protective resource caps (`queryObjects`, `samplesM`, `connections`). SeisComP 7 (late 2025) also updated the schema to v0.14 with 64-bit timestamps and ARM64 support.

Architectural limitations in SeisComP `fdsnws` are:

1. Single-process Python Twisted reactor and GIL contention: CPU-heavy XML serialization, sorting, and filtering cannot scale across cores inside one process and stall concurrent I/O callbacks.
2. XML/XSLT DOM overhead: building StationXML/QuakeML trees and transforming SCML objects causes high peak RAM allocation on large `level=response` or catalog responses.
3. External `scardac` daemon plus RDBMS coupling: archive availability requires periodically running `scardac` to scan SDS directories into MySQL/PostgreSQL (`DataExtent`, `DataAttributeExtent`, `DataSegment` rows), introducing ingest-to-query lag, database lock contention, and historical reliance on `/fdsnws/ext/availability/1/`.
4. Waveform buffering and missing `dataselect` filters: `recordBulkSize` (102,400 bytes default) buffers per connection; `quality`, `minimumlength`, `longestonly`, and miniSEED 3 are unsupported.
5. Legacy authentication: built-in `queryauth` relies on `htpasswd` files for HTTP Basic/Digest; federated OIDC/JWT access must be added externally via reverse proxies.

### Modern reference implementations

1. EarthScope (`https://service.earthscope.org/fdsnws/...`): cloud-hosted services that retired `irisws-timeseries` (August 2026) and deprecated `quality`, `minimumlength`, `longestonly`, `matchtimeseries`, and `includeavailability` while requiring EarthScope user auth/JWT tokens for NSF NGF downloads.
2. EarthScope/IRIS `portable-fdsnws-dataselect` and `mseedindex` (`https://iris-edu.github.io/portable-fdsnws-dataselect/`): indexes miniSEED files in a lightweight SQLite database (`mseedindex`) to enable byte-offset archive seeks without a central MySQL/PostgreSQL server.
3. ORFEUS/EIDA (`https://github.com/EIDA/fdsnws_scripts`): uses `fdsnws_fetch`, `fdsnws2sds`, and `fdsnavail` heavily against POST selection and `fdsnws-availability`, while transitioning from PGP-signed EIDA `/auth` tokens toward Geo-INQUIRE OIDC/JWT AAI.
4. USGS ComCat and EMSC (`earthquake.usgs.gov`, `seismicportal.eu`): provide `format=geojson` and `/openapi.json` (OpenAPI 3.x) alongside mandatory QuakeML and WADL.

### Strict expectations of real-world clients

1. ObsPy (`obspy.clients.fdsn.Client` and `WADLParser`, `https://github.com/obspy/obspy/tree/master/obspy/clients/fdsn`):
   - Fetches `/fdsnws/{dataselect,station,event}/1/application.wadl` and `/version` during `Client(base_url)` initialization.
   - `WADLParser` expects the exact `http://wadl.dev.java.net/2009/02` namespace, `<resource path="query">` (and `queryauth`/`auth`), `<method>`, `<request>`, and `<param name="..." type="xsd:..." default="..." required="...">`.
   - Older ObsPy versions raise `AttributeError` when a `<param>` lacks a non-empty `<doc>` element.
   - Declaring alphanumeric parameters such as `eventid` with `xsd:integer` breaks validation; use `xsd:string`.
   - `client.set_eida_token()` aborts immediately if `dataselect/1/application.wadl` omits `<resource path="auth">`.
   - HTTP-to-HTTPS redirects on WADL base URLs or POST endpoints break older `urllib` clients.
   - ObsPy `Client` has no standalone `get_availability()` method for `fdsnws-availability`; `MassDownloader` relies on `get_stations(..., includeavailability=True, matchtimeseries=True)` or external tools.
2. `fdsnws_fetch` / `fdsnws2sds` / `fdsnavail` (`EIDA/fdsnws_scripts`): relies heavily on POST batch bodies (`--` for empty locations), `204`/`404` empty responses, EIDA `/auth` to `/queryauth`, and `fdsnws-availability` (`text`, `json`, `request`).
3. SeisComP `fdsnws://` / `fdsnwss://` RecordStream: skips discovery and reads raw concatenated miniSEED from `/fdsnws/dataselect/1/query` without credential negotiation in the base URL.
4. Pyrocko (`pyrocko.client.fdsn`): inspects `application.wadl` to validate parameters and uses bulk POST queries.

## CrustComP and SeedCrust integration baseline

Direct inspection of `crustcomp@398d39c` and `seedcrust@1fbdecf` establishes these existing capabilities and gaps:

1. `crust-inventory` (`crates/crust-inventory/src/model.rs` in `crustcomp@398d39c`): compiles `$CRUSTCOMP_ROOT/etc/inventory/` (StationXML, SC3ML, Dataless SEED) into `var/cache/inventory.rkyv` (`MmapInventory`), exposing `Network`, `Station`, and `Channel` geometry (`latitude`, `longitude`, `elevation`, `depth`, `azimuth`, `dip`, `sample_rate`, `sensor_description`, `stage_gain`, `gain_units`, `start`, `end`). It does not currently persist full poles/zeros, FIR coefficients, multi-stage response cascades, or `restrictedStatus` attributes. Supporting `fdsnws-station` at `level=response` requires parsing `$CRUSTCOMP_ROOT/etc/inventory/` directly (or building a dedicated response cache) without bloating `inventory.rkyv` for real-time Plugins.
2. Event backend gap: `crustcomp@398d39c` has no event database or `crust-bus` Plugin yet (`crustcomp/docs/PLAN.md` lists `crust-bus`, `crust-loc`, `crust-mag`, `crust-event`, and `crust-fdsnws` as future separate Plugins).
3. Available SeedCrust crates and Plugins (`seedcrust@1fbdecf`):
   - `crates/crust-mseed` (`#![forbid(unsafe_code)]`): miniSEED v2/v3 parser and encoder, `SourceId`, leap-second-aware `NsTime`, and `repack_to_v2`/`repack_to_v3`.
   - `crates/crust-recordstream`: async `RecordStream` (`shm://` with `OverrunGap` SeedLink backfill, `slink://`, `slinks://`, `auto`).
   - `crates/crust-logging`: shared `tracing_subscriber` output to `stderr` (JSON in daemon mode, human-readable in CLI mode).
   - `plugins/seedcrust`: persistent `mmap` `RingBuffer` (`var/data/seedcrust/ring.bin`) with 64-bit `Sequence` and `RingIndexEntry` metadata, plus lock-free `shm://` egress.
   - `plugins/crustarc`: `SDS`, `BUD`, `DLOG`, and custom archive layouts (`plugins/crustarc/src/archive.rs`) with atomic `#V2`/legacy `crustarc.state` checkpoints.
   - `crust_plugin_sdk::ScopeFilter` (`crustcomp/crates/crust-plugin-sdk/src/scope.rs`): generic `tag:<tag>`, `net:<NET>`, and `<NET.STA>` visibility filtering for restricted/scoped station enforcement.

## Modern compliant architecture patterns

A Rust Plugin built on CrustComP can eliminate SeisComP `fdsnws` bottlenecks while keeping strict FDSN v1.x client compatibility:

1. Hybrid hot and cold waveform streaming: stream cold historical miniSEED via direct byte-range reads from `crustarc` archive files (`SDS`/`BUD`/`DLOG`) seamlessly joined with recent unarchived packets from `seedcrust` (`ring.bin` or `slink://`/`shm://`) over chunked HTTP responses, keeping per-connection RAM constant and preserving whole archival records by default.
2. Embedded incremental availability and byte-offset index: replace external `scardac` and MySQL/PostgreSQL with an embedded incremental index (similar to `mseedindex` SQLite WAL or embedded B-tree) mapping `(source_id, quality, sample_rate, start_ns, end_ns, file_id, byte_offset, byte_len, updated_ns)`. One index serves `/fdsnws/availability/1/{query,extent}`, powers `includeavailability` and `matchtimeseries` on `fdsnws-station`, enables O(log N) byte-range seeks for `fdsnws-dataselect` (including `minimumlength`/`longestonly` pre-filtering), and can optionally alias `/fdsnws/ext/availability/1/*`.
3. Forward-only streaming XML serialization: write StationXML v1.2 (`schemaVersion="1.2"`, `sourceID="FDSN:..."`) and QuakeML v1.2 directly to buffered HTTP chunks with O(1) memory across multi-core Tokio worker threads, avoiding DOM/XSLT allocation spikes.
4. Dual authentication plus stateless EIDA bridge: accept both RFC 7616/2617 HTTP Digest (on `/queryauth` and `/extentauth`) and `Authorization: Bearer <JWT>` validated locally against OIDC JWKS (aligning with `FDSN/Review-New-Auth-Proposal`), enforced via `ScopeFilter`. Optionally expose `POST /fdsnws/dataselect/1/auth` (declared in `application.wadl`) returning short-lived HMAC-derived Digest credentials so ObsPy `set_eida_token()` works with zero server-side session state.
5. Modern HTTP transport and operator ergonomics: support HTTP/1.1 + HTTP/2 over TLS, apply `gzip`/`zstd` compression only when requested via `Accept-Encoding`, emit `ETag`/`Last-Modified` on static/historical endpoints, ship static-verified ObsPy-hardened `application.wadl` (every `<param>` with `<doc>`, `xsd:string` IDs, matching enabled resources) alongside `/openapi.json` (OpenAPI 3.1) and a modern query builder UI, support opt-in `format=miniseed3` (`application/vnd.fdsn.mseed3`) and `format=geojson`, and expose Prometheus `/metrics` plus token-bucket rate limiting and concurrency caps returning spec-compliant `413`/`503` `text/plain` bodies.

## Primary sources

- FDSN Web Services Portal: https://www.fdsn.org/webservices/
- FDSN Commonalities v1.2: https://doi.org/10.7914/qs23-s694 , https://github.com/FDSN/WebServiceSpecificationCommonalities
- `fdsnws-station` v1.1: https://doi.org/10.7914/8kk4-wr41 , https://github.com/FDSN/fdsnws-station
- `fdsnws-dataselect` v1.1: https://doi.org/10.7914/qfep-3z75 , https://github.com/FDSN/fdsnws-dataselect
- `fdsnws-event` v1.2: https://doi.org/10.7914/ves9-xk66 , https://github.com/FDSN/fdsnws-event
- `fdsnws-availability` v1.0: https://doi.org/10.7914/cdd8-1798 , https://github.com/FDSN/fdsnws-availability
- FDSN StationXML v1.2: https://www.fdsn.org/xml/station/ , https://github.com/FDSN/StationXML
- FDSN Source Identifiers v1.0: https://docs.fdsn.org/projects/source-identifiers/ , https://github.com/FDSN/source-identifiers
- FDSN miniSEED 3: https://docs.fdsn.org/projects/miniseed3/
- FDSN Auth Proposal Review: https://github.com/FDSN/Review-New-Auth-Proposal
- FDSN JSON Metadata: https://github.com/FDSN/JSON-metadata
- QuakeML v1.2: https://quake.ethz.ch/quakeml/
- SeisComP `fdsnws` and `scardac`: https://www.seiscomp.de/doc/apps/fdsnws.html , https://www.seiscomp.de/doc/apps/scardac.html , https://github.com/SeisComP/seiscomp , local `../seiscomp/doc/base/tutorials/servefdsnws.rst`
- EarthScope & `portable-fdsnws-dataselect`: https://service.earthscope.org/fdsnws/dataselect/1/ , https://iris-edu.github.io/portable-fdsnws-dataselect/
- EIDA `fdsnws_scripts`: https://github.com/EIDA/fdsnws_scripts
- ObsPy FDSN client & `WADLParser`: https://github.com/obspy/obspy/tree/master/obspy/clients/fdsn
- Pyrocko FDSN client: https://pyrocko.org/
- USGS ComCat FDSNWS Event: https://earthquake.usgs.gov/fdsnws/event/1/
