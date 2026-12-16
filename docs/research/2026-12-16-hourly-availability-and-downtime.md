# Hourly waveform availability and historical downtime

**Status:** Advisory research for optional per-site downtime JSON and hourly availability percentages. This does not change the accepted Phase 2 fixes or amend an ADR.

## Recommendation

Use the `crust-fdsnws` archive `spans` index as the source of historical waveform coverage. Derive hourly availability by intersecting each expected channel's indexed spans with UTC hour windows, unioning overlaps, and dividing covered duration by eligible duration. Use `crust-watcher` as a companion source for current feed health and upstream-reported gaps. It does not retain an authoritative historical record of those gaps, and SeedLink v4 does not provide `INFO GAPS`.

Treat `site` as the existing station identity (`network.station`, corresponding to watcher `NET_STA`) for the first version. The watcher already enriches that station with inventory `site_name`, coordinates and tags; those are useful display/filter fields, but name or coordinate alone is not a safe key because distinct stations can share them. Keep location and channel in the expected-stream key. If a product later needs a physical campus/site combining multiple stations, make that an explicit configured group.

Availability needs an expected-channel denominator. Use channel inventory epochs (or an explicit expected stream configuration) to say when each `network.station.location.channel` was meant to exist. For hour `H=[h,h+1h)`, clip the channel epoch and archive spans to `H`; add the lengths of the **union** of span intersections. For a site percentage, sum covered channel-seconds over expected channel-seconds across channels and divide. This yields a duration-based availability estimate; it is not sample-level loss accounting. Return `null`/no-data where the expected denominator is zero, and identify partially active hours. Do not treat an unobserved channel as 0% unless inventory says it was expected.

Recommended output should carry the hour start in UTC, station key, `available_percent`, expected and covered channel-seconds (or expected channel count plus duration), source/index `generated_at`, and a freshness/lag indicator. A downtime interval is the complement of merged archive spans within an expected epoch and a requested historical window. Keep upstream watcher gaps as separately attributed observations rather than silently merging them into archive downtime.

## Why the watcher is not the historical source

The watcher polls `INFO STREAMS` and, when configured and supported, `INFO GAPS`. Its gap DTO includes target, station, location, channel, data type and start/end times. Each successful gap poll replaces that target's prior gap rows in memory. Thus `/api/v1/gaps` represents a current upstream report, not a durable gap ledger. The code clears stale gaps for SeedLink v4 because the protocol removed `INFO GAPS`; stream `last_data` and `last_feed` snapshots are persisted separately. These distinctions are visible in the [poller](../../plugins/crust-watcher/src/ingest.rs#L175), [state update](../../plugins/crust-watcher/src/state.rs#L544), and [watcher response DTOs](../../plugins/crust-watcher/src/state.rs#L392). The existing API contract describes latency snapshots and opt-in Prometheus, not historical completeness ([ADR-0002](../adr/0002-crust-watcher-json-api-and-monitoring-contract.md)).

The watcher remains valuable for near-real-time operations: a recent feed interruption can precede archive persistence, and upstream gap reports may expose an operational problem before the archive index catches up. It is not universally available across SeedLink versions or upstream implementations, and its target/group identity is not the archive's durable archive-root identity. It should therefore annotate current state, not determine historical JSON percentages.

## What the FDSN availability index can and cannot say

`crust-fdsnws` scans miniSEED archive files into sections and spans keyed by network, station, location, channel, quality and sample rate. Its scanner records an exclusive end (`start + sample_count / sample_rate`) and merges adjacent spans only when sample rates match and the time difference is within half a sample period. This is a good basis for fast historical coverage, but it is an archive index, not a claim that all expected data have arrived. See [scanner record parsing](../../plugins/crust-fdsnws/src/index/scanner.rs#L828) and [contiguity rule](../../plugins/crust-fdsnws/src/index/scanner.rs#L993), and the schema contract in [ADR-0008](../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md).

The archive watcher combines filesystem notifications with startup reconciliation and periodic sweeps. Notifications are debounced; missed events trigger reconciliation. SQLite uses a Span Snapshot; with external PostgreSQL/MySQL backends that snapshot is opt-in. Where enabled, it refreshes on local writes and on the configured sweep cadence (60 seconds by default); writes by another process can therefore be committed in SQL before becoming visible in the snapshot. A returned zero-coverage interval may mean a real archive gap, late waveform arrival, a missed/queued scan, or snapshot lag. Expose index freshness or scan watermark and avoid presenting recent hours as final. This is the bounded-staleness point documented by [ADR-0012](../adr/0012-span-snapshot-bounded-staleness.md), reflected in the [indexer lifecycle](../../plugins/crust-fdsnws/src/index/watcher.rs#L225) and snapshot refresh code.

FDSN availability itself reports either full-resolution timespans (`query`) or only earliest/latest extent (`extent`); extent is insufficient to reconstruct internal gaps. The standard also defines merge rules and a `mergegaps` tolerance, so a product must distinguish deliberate availability-response gap merging from measured coverage. For aggregation, read unmerged spans or use a zero tolerance, then apply the hourly union policy explicitly. The [FDSN availability specification](https://www.fdsn.org/webservices/fdsnws-availability-1.0.pdf) defines query versus extent and the merge options. Its spans describe data known to the service; they do not define the site's expected channel inventory.

The [FDSN StationXML schema](https://github.com/FDSN/StationXML/blob/main/fdsn-station.xsd) provides channel `startDate` and `endDate` epochs and notes that availability spans may be request-limited/transient. That makes inventory a plausible expected-stream denominator, but it must be versioned and interpreted consistently: stale or incomplete metadata can produce false outages. An operator-supplied expected-channel inventory is a useful alternative where StationXML does not reflect operational expectations.

## Gap calculation and boundaries

Use half-open UTC intervals internally, `[start,end)`, matching the scanner's exclusive end. Split output on exact UTC hour boundaries. Intersect a span with an hour only when `span.start < hour.end && span.end > hour.start`; the overlap length is `max(0, min(span.end,hour.end)-max(span.start,hour.start))`. Merge overlapping and duplicate spans per expected channel before measuring, including duplicate coverage from multiple archive roots or quality variants, so availability cannot exceed 100%. If sample-rate or channel epochs change, keep their identity/epoch boundaries explicit; aggregate duration for the site only after coverage is unioned per expected channel. Avoid using archive spans' min/max extent as the denominator, as that would hide leading and trailing downtime.

ObsPy is a useful primary implementation reference, not a specification for this feature. `Stream.get_gaps()` compares adjacent traces with the same SEED ID, reports gaps **and overlaps**, and documents that it does not sort/check station/channel identity for the caller. The ObsPy `scan` command accepts a fixed time range, counts missing leading/trailing data as well as internal gaps, and computes percentage from duration. This supports explicit window bounds and per-channel grouping, while also showing why overlap normalization and identity selection must be deliberate ([`get_gaps` source](https://github.com/obspy/obspy/blob/master/obspy/core/stream.py), [`scan` percentage and boundary logic](https://github.com/obspy/obspy/blob/master/obspy/imaging/scripts/scan.py#L2640-L2735)).

Late data should repair historical results: recompute from the current span union, permit percentages/downtime intervals to change, and expose `generated_at` or `index_updated_at`. Persisting a one-time “downtime event” without later reconciliation would turn ordinary indexing delay into a permanent false outage. Conversely, no waveform in an hour before a channel's inventory start or after its end is not downtime. A channel active for only part of an hour has only that partial interval in its denominator; the site-level ratio uses all expected channel-seconds that hour.

## Watcher, FDSN, and cooperation

| Approach | Historical coverage | Current operational signal | Main limitation |
|---|---|---|---|
| Watcher only | No reliable history from current gap API | Strong for feed/data latency; upstream `INFO GAPS` when available | Gaps are poll-replaced; v4 has no `INFO GAPS`; observed streams alone do not define expected channels |
| FDSN index only | Best available source for persisted archive coverage | Can lag live receipt and archive scan/index publication | Archive presence is not expected inventory; a recent apparent gap can be late data or stale index |
| Cooperation (recommended) | FDSN-derived intervals and hourly percentages | Watcher latency and current gap observations alongside them | Requires provenance and freshness fields so different meanings are not conflated |

If retaining watcher gap history later becomes a requirement, add a durable event/observation store with target, protocol/version, stream key, observed-at time, upstream interval and replacement/poll status. Do not assume the current in-memory `/api/v1/gaps` rows can be replayed as historical truth.

## Database implications

The hour calculation does not require TimescaleDB. PostgreSQL provides timestamp `generate_series`, which can generate an explicit UTC hour grid for a bounded report; the existing SQL `spans` rows can be intersected with that grid. [PostgreSQL's `generate_series`](https://www.postgresql.org/docs/current/functions-srf.html) is sufficient for this pattern. TimescaleDB's `time_bucket_gapfill` can create empty time buckets for aggregate queries and leaves them `NULL` unless a fill method such as `locf` or `interpolate` is selected ([official API docs](https://docs.timescale.com/api/latest/hyperfunctions/gapfilling/time_bucket_gapfill/)). Gap filling is presentation support, not a source of expected-channel semantics; never fill a no-data bucket with zero/100% without applying the inventory denominator.

Given ADR-0008's SQLite/PostgreSQL/MySQL portability, implement the core interval math in shared application logic or portable SQL unless a PostgreSQL-only deployment explicitly accepts the tradeoff. TimescaleDB is optional and not needed for hourly output; precomputed hourly JSON/materialization should be considered only if query volume warrants it, with late-data invalidation/recomputation designed in from the start.

## Sources and repository context

- [ObsPy `Stream.get_gaps` implementation](https://github.com/obspy/obspy/blob/master/obspy/core/stream.py)
- [ObsPy `scan` implementation](https://github.com/obspy/obspy/blob/master/obspy/imaging/scripts/scan.py)
- [FDSN web service specifications index](https://www.fdsn.org/webservices/) and [fdsnws-availability 1.0 PDF](https://www.fdsn.org/webservices/fdsnws-availability-1.0.pdf)
- [FDSN StationXML schema](https://github.com/FDSN/StationXML/blob/main/fdsn-station.xsd)
- [PostgreSQL set-returning functions](https://www.postgresql.org/docs/current/functions-srf.html)
- [TimescaleDB `time_bucket_gapfill`](https://docs.timescale.com/api/latest/hyperfunctions/gapfilling/time_bucket_gapfill/)
- Repository vocabulary: [GLOSSARY](../../GLOSSARY.md)
- Decisions consulted: [ADR-0002](../adr/0002-crust-watcher-json-api-and-monitoring-contract.md), [ADR-0007](../adr/0007-crust-fdsnws-plugin-config-auth-and-bundles.md), [ADR-0008](../adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md), [ADR-0012](../adr/0012-span-snapshot-bounded-staleness.md)
