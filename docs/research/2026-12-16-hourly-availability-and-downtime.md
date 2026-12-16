# Hourly waveform availability and historical downtime

**Status:** Advisory research for optional per-site downtime JSON and hourly availability percentages. This does not change the accepted Phase 2 fixes or amend an ADR.

## Recommendation

Use `crust-watcher` for observed station downtime and `crust-fdsnws` for archive gaps and hourly waveform availability. Make the two features independently configurable and off by default. Both can report the same incident with different timestamps, and backfill can resolve the archive gap while the observed interruption stays in the monitoring history. Use separate source identifiers and preserve the evidence in each history.

Treat `site` as the existing station identity (`network.station`, corresponding to watcher `NET_STA`) for the first version. The watcher already enriches that station with inventory `site_name`, coordinates and tags; those are useful display/filter fields, but name or coordinate alone is not a safe key because distinct stations can share them. Keep location and channel in the expected-stream key. If a product later needs a physical campus/site combining multiple stations, make that an explicit configured group.

## Station downtime policy

Evaluate every channel active in Inventory for the station at the evaluation time. A channel becomes unavailable when the age of its newest waveform sample exceeds the configured threshold. The default threshold is 1,800 seconds. A station is `down` when every expected channel exceeds the threshold and `degraded` when some do. At the exact threshold, the channel has yet to exceed it. For station AAAA with channel ages of 31 minutes (HNZ), 29 minutes (HNE), and 32 minutes (HNN), the rolled-up status is `degraded`, with HNZ and HNN affected.

Proposed watcher configuration:

```toml
[downtime]
enabled = false
threshold_secs = 1800
```

The JSON history should carry the station, affected SourceIds, threshold, status, evidence source, start and end of the interval, and when the observation was made. An open interval has no `ended_at`. For each watcher transition, persist when data last advanced and when the monitor observed the transition. Use Data Latency for the threshold and keep Feed Latency or upstream polling errors as supporting evidence. Record an explicit evidence gap when the watcher lacks a valid observation or there is no known active Inventory. That keeps the incident history to the two agreed statuses. Use Inventory or observation start to bound the earliest outage a never-seen channel can establish. Polling cadence limits the accuracy of transition timestamps.

For archive history, keep the waveform gap boundaries from the index, the time the gap was computed, and freshness or watermark information. Apply the threshold to the duration of continuous per-channel loss and aggregate only the times where the expected channel set meets the selected station status. Mark recent hours `provisional` while the archive or index catches up. After backfill or a metadata correction, recalculate the affected percentages and archive gap intervals. The watcher retains the original feed interruption independently.

## Hourly availability

Availability needs an expected-channel denominator. Use channel inventory epochs (or an explicit expected stream configuration) to say when each `network.station.location.channel` was meant to exist. For hour `H=[h,h+1h)`, clip the channel epoch and archive spans to `H`; add the lengths of the **union** of span intersections. For a site percentage, sum covered channel-seconds over expected channel-seconds across channels and divide. This yields a duration-based availability estimate; it is not sample-level loss accounting. Return `null`/no-data where the expected denominator is zero, and identify partially active hours. Do not treat an unobserved channel as 0% unless inventory says it was expected.

Recommended output should carry the hour start in UTC, station key, `available_percent`, expected and covered channel-seconds (or expected channel count plus duration), source/index `generated_at`, and a freshness/lag indicator. An archive gap is the complement of merged archive spans within an expected epoch and a requested historical window. For example, two overlapping spans covering 45 distinct minutes of a full expected hour produce 75% availability.

## Why the watcher is not the historical source

The watcher polls `INFO STREAMS` and, when configured and supported, `INFO GAPS`. Its gap DTO includes target, station, location, channel, data type and start/end times. Each successful gap poll replaces that target's prior gap rows in memory. Thus `/api/v1/gaps` represents a current upstream report, not a durable gap ledger. The code clears stale gaps for SeedLink v4 because the protocol removed `INFO GAPS`; stream `last_data` and `last_feed` snapshots are persisted separately. These distinctions are visible in the [poller](../../plugins/crust-watcher/src/ingest.rs#L175), [state update](../../plugins/crust-watcher/src/state.rs#L544), and [watcher response DTOs](../../plugins/crust-watcher/src/state.rs#L392). The existing API contract describes latency snapshots and opt-in Prometheus, not historical completeness ([ADR-0002](../adr/0002-crust-watcher-json-api-and-monitoring-contract.md)).

The watcher remains valuable for near-real-time operations: a recent feed interruption can precede archive persistence, and upstream gap reports may expose an operational problem before the archive index catches up. It is not universally available across SeedLink versions or upstream implementations, and its target/group identity is not the archive's durable archive-root identity. It should therefore annotate current state, not determine historical JSON percentages.

## What the FDSN availability index can and cannot say

`crust-fdsnws` scans miniSEED archive files into sections and spans keyed by network, station, location, channel, quality and sample rate. Its scanner records an exclusive end (`start + sample_count / sample_rate`) and merges adjacent spans only when sample rates match and the time difference is within half a sample period. This is a good basis for fast historical coverage, but it is an archive index, not a claim that all expected data have arrived. See [scanner record parsing](../../plugins/crust-fdsnws/src/index/scanner.rs#L842) and [contiguity rule](../../plugins/crust-fdsnws/src/index/scanner.rs#L1087), and the schema contract in [ADR-0008](../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md).

The archive watcher combines filesystem notifications with startup reconciliation and periodic sweeps. Notifications are debounced; missed events trigger reconciliation. SQLite uses a Span Snapshot; with external PostgreSQL/MySQL backends that snapshot is opt-in. Where enabled, it refreshes on local writes and on the configured sweep cadence (60 seconds by default); writes by another process can therefore be committed in SQL before becoming visible in the snapshot. A returned zero-coverage interval may mean a real archive gap, late waveform arrival, a missed/queued scan, or snapshot lag. Expose index freshness or scan watermark and avoid presenting recent hours as final. This is the bounded-staleness point documented by [ADR-0012](../adr/0012-span-snapshot-bounded-staleness.md), reflected in the [indexer lifecycle](../../plugins/crust-fdsnws/src/index/watcher.rs#L241) and snapshot refresh code.

FDSN availability itself reports either full-resolution timespans (`query`) or only earliest/latest extent (`extent`); extent is insufficient to reconstruct internal gaps. The standard also defines merge rules and a `mergegaps` tolerance, so a product must distinguish deliberate availability-response gap merging from measured coverage. For aggregation, read unmerged spans or use a zero tolerance, then apply the hourly union policy explicitly. The [FDSN availability specification](https://www.fdsn.org/webservices/fdsnws-availability-1.0.pdf) defines query versus extent and the merge options. Its spans describe data known to the service; they do not define the site's expected channel inventory.

The [FDSN StationXML schema](https://github.com/FDSN/StationXML/blob/main/fdsn-station.xsd) provides channel `startDate` and `endDate` epochs and notes that availability spans may be request-limited/transient. That makes inventory a plausible expected-stream denominator, but it must be versioned and interpreted consistently: stale or incomplete metadata can produce false outages. An operator-supplied expected-channel inventory is a useful alternative where StationXML does not reflect operational expectations.

## Gap calculation and boundaries

Use half-open UTC intervals internally, `[start,end)`, matching the scanner's exclusive end. Split output on exact UTC hour boundaries. Intersect a span with an hour only when `span.start < hour.end && span.end > hour.start`; the overlap length is `max(0, min(span.end,hour.end)-max(span.start,hour.start))`. Merge overlapping and duplicate spans per expected channel before measuring, including duplicate coverage from multiple archive roots or quality variants, so availability cannot exceed 100%. If sample-rate or channel epochs change, keep their identity/epoch boundaries explicit; aggregate duration for the site only after coverage is unioned per expected channel. Avoid using archive spans' min/max extent as the denominator, as that would hide leading and trailing Archive Gaps.

ObsPy is a useful primary implementation reference, not a specification for this feature. `Stream.get_gaps()` compares adjacent traces with the same SEED ID, reports gaps **and overlaps**, and documents that it does not sort/check station/channel identity for the caller. The ObsPy `scan` command accepts a fixed time range, counts missing leading/trailing data as well as internal gaps, and computes percentage from duration. This supports explicit window bounds and per-channel grouping, while also showing why overlap normalization and identity selection must be deliberate ([`get_gaps` source](https://github.com/obspy/obspy/blob/9079f60ba41869db6b497561047cf3b4530e13c1/obspy/core/stream.py#L747), [`scan` percentage and boundary logic](https://github.com/obspy/obspy/blob/9079f60ba41869db6b497561047cf3b4530e13c1/obspy/imaging/scripts/scan.py#L511-L562)).

Late data should repair historical results: recompute from the current span union, permit percentages and Archive Gap intervals to change, and expose `generated_at` or `index_updated_at`. Persisting a one-time Archive Gap without later reconciliation would turn ordinary indexing delay into a permanent false outage. Feed outages observed by `crust-watcher` are a separate record and are not rewritten by backfill. Conversely, no waveform in an hour before a channel's inventory start or after its end is not an Archive Gap. A channel active for only part of an hour has only that partial interval in its denominator; the site-level ratio uses all expected channel-seconds that hour.

## Watcher, FDSN, and cooperation

| Approach | Historical coverage | Current operational signal | Main limitation |
|---|---|---|---|
| Watcher only | No reliable history from current gap API | Strong for feed/data latency; upstream `INFO GAPS` when available | Gaps are poll-replaced; v4 has no `INFO GAPS`; observed streams alone do not define expected channels |
| FDSN index only | Best available source for persisted archive coverage | Can lag live receipt and archive scan/index publication | Archive presence is not expected inventory; a recent apparent gap can be late data or stale index |
| Cooperation (recommended) | FDSN-derived intervals and hourly percentages | Durable watcher transitions with latest latency observations | Requires monitoring persistence, provenance and freshness fields |

A durable watcher store should persist transitions and recover an open interval across restart. Include target and observation method (live stream, polling, or upstream gap report) so callers can interpret transition certainty. Expose the watcher history under its versioned station API. Expose archive gaps and hourly JSON in an opt-in `crust-fdsnws` extension endpoint that applies the existing Scope and authorization checks. The standard FDSN `/query` and `/extent` contracts continue to serve standards-compliant segments and extents.

## Database recommendation

**TimescaleDB on PostgreSQL is the primary recommendation for deployments that want a dedicated time-series store.** Use it for durable watcher observations and, where report volume justifies persistence, derived hourly coverage. The archive index remains the source of waveform coverage. Recompute closed and provisional hour rows from current spans and Inventory, and upsert by station or SourceId and UTC hour. This makes a backfill update the existing hour. Continuous aggregates can accelerate coarser rollups over those rows, with an explicit refresh range for late corrections. Operating the extension adds deployment and backup work, and its SQL features are specific to PostgreSQL. [TimescaleDB continuous aggregates](https://www.tigerdata.com/docs/learn/continuous-aggregates)

The hour calculation does not require TimescaleDB. PostgreSQL provides timestamp `generate_series`, which can generate an explicit UTC hour grid for a bounded report; the existing SQL `spans` rows can be intersected with that grid. [PostgreSQL's `generate_series`](https://www.postgresql.org/docs/current/functions-srf.html) is sufficient for this pattern. TimescaleDB's `time_bucket_gapfill` can create empty time buckets for aggregate queries and leaves them `NULL` unless a fill method such as `locf` or `interpolate` is selected ([official API docs](https://docs.timescale.com/api/latest/hyperfunctions/gapfilling/time_bucket_gapfill/)). Gap filling is presentation support, not a source of expected-channel semantics; never fill a no-data bucket with zero/100% without applying the inventory denominator.

Given ADR-0008's SQLite/PostgreSQL/MySQL portability, implement the core interval math in shared application logic or portable SQL unless a PostgreSQL-only deployment explicitly accepts the tradeoff. SQLite, PostgreSQL and MySQL/MariaDB remain viable for deriving the same result from the existing index. Specify the retention period, recent-hour finalization delay, allowed request range, and backfill correction policy before building the feature.

## Sources and repository context

- [ObsPy `Stream.get_gaps` implementation](https://github.com/obspy/obspy/blob/9079f60ba41869db6b497561047cf3b4530e13c1/obspy/core/stream.py#L747)
- [ObsPy `scan` implementation](https://github.com/obspy/obspy/blob/9079f60ba41869db6b497561047cf3b4530e13c1/obspy/imaging/scripts/scan.py)
- [FDSN web service specifications index](https://www.fdsn.org/webservices/) and [fdsnws-availability 1.0 PDF](https://www.fdsn.org/webservices/fdsnws-availability-1.0.pdf)
- [FDSN StationXML schema](https://github.com/FDSN/StationXML/blob/main/fdsn-station.xsd)
- [PostgreSQL set-returning functions](https://www.postgresql.org/docs/current/functions-srf.html)
- [TimescaleDB `time_bucket_gapfill`](https://docs.timescale.com/api/latest/hyperfunctions/gapfilling/time_bucket_gapfill/)
- Repository vocabulary: [GLOSSARY](../../GLOSSARY.md)
- Decisions consulted: [ADR-0002](../adr/0002-crust-watcher-json-api-and-monitoring-contract.md), [ADR-0007](../adr/0007-crust-fdsnws-plugin-config-auth-and-bundles.md), [ADR-0008](../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md), [ADR-0012](../adr/0012-span-snapshot-bounded-staleness.md)
