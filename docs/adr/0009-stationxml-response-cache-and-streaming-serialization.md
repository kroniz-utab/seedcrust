---
status: accepted
---

# Two-Tier `StationCache` (`rkyv`) and O(1)-Memory StationXML 1.2 Streaming (`fdsnws-station` v1.1)

`crust-fdsnws` serves all four `fdsnws-station` v1.1 levels (`network`, `station`, `channel`, `response`) using a dedicated two-tier `rkyv` `StationCache` (`var/cache/crust-fdsnws/station-cache.rkyv`) and `quick-xml` 0.42 streaming serialization over `$CRUSTCOMP_ROOT/etc/inventory/`.

## Considered Options

- **Read only `crust-inventory`'s existing `var/cache/inventory.rkyv` (`MmapInventory`)**: Rejected because `crust-inventory` (`crustcomp@398d39c`) intentionally drops poles/zeros, FIR coefficients, multi-stage cascades, decimation, sensitivity frequencies, comments, and `restrictedStatus` to keep `inventory.rkyv` lean for real-time Plugins (`kroniz-utab/crustcomp#22`).
- **Build full StationXML DOM trees per request in memory**: Rejected because DOM construction causes SeisComP-style memory spikes under concurrent `level=response` queries.
- **Two-tier content-addressed `StationCache` + `quick-xml` 0.42 O(1)-memory streaming (Chosen)**: Parses `$CRUSTCOMP_ROOT/etc/inventory/` (StationXML 1.x, SC3ML, Dataless SEED) into a deduplicated `rkyv` cache and streams responses in bounded chunks.

## Decision Details

- **Two-Tier `StationCache` (`var/cache/crust-fdsnws/station-cache.rkyv`)**:
  - **Tier 1 (Metadata & filter index)**: `rkyv`-serializable `Network`, `Station`, and `Channel` records carrying geometry, `Scale`, `ScaleFrequency`, `ScaleUnits`, `sample_rate`, `sensor_description`, `start`/`end` epochs, `updated_ns`, canonical FDSN `SourceId`, `restricted_status`, summary metadata (`WaterLevel`, `Comments`, `Equipment`), and `response_blob_id: Option<u32>`. Supports `level=network|station|channel` and `format=text` without loading response payloads.
  - **Tier 2 (Content-addressed `<Response>` pool)**: Each unique canonical StationXML 1.2 `<Response>...</Response>` XML subtree is SHA-256 hashed and stored once in a deduplicated blob pool (compiling SC3ML and Dataless SEED response stages into canonical StationXML 1.2 at cache-build time).
  - Written atomically via temp file + `rename()` and hot-swapped lock-free via `ArcSwap` on startup, `crustcomp reload` (`on_reload`), and debounced `notify` watches on `$CRUSTCOMP_ROOT/etc/inventory/`.
- **Filtering, Restrictions, & Availability Join**:
  - Geo filtering applies at `Station` level: bounding box (including antimeridian wrap `minlon > maxlon`) and Haversine radial (`lat`, `lon`, `minradius`, `maxradius`; HTTP `400` on mixed box+radial or partial radial without radius).
  - Epoch boundaries (`startbefore`, `startafter`, `endbefore`, `endafter`) are GET-only (`400` if supplied in POST bodies); `updatedafter` obeys strict FDSN spelling (rejecting SeisComP's `updateafter` typo).
  - `includerestricted` defaults to `false` (configurable per operator and mirrored accurately in `application.wadl`), and every query intersects `ScopeFilter` plus authenticated `AuthIdentity`.
  - When `includeavailability=true` or `matchtimeseries=true`, a short pre-stream `AvailabilityIndexDriver` `spans` read fetches matching extents/spans and injects StationXML 1.2 `<DataAvailability>` (`<Extent>`/`<Span>`) before XML streaming begins.
- **O(1)-Memory Streaming & Outputs**:
  - Emits StationXML 1.2 (`schemaVersion="1.2"`, `sourceID="FDSN:..."`, `<Response>` verbatim from Tier 2) or `format=text` (sorted by `(Network, Station, Location, Channel, StartDate)`, using spec header `ScaleFrequency`) via `quick-xml` 0.42 into a bounded `64 KiB` chunk stream (`tokio::sync::mpsc` -> `axum::body::Body::from_stream`).
  - `level=response` with `format=text` returns HTTP `400`. Conditional `If-Modified-Since` returns `304 Not Modified` only when matching items exist (`204`/`404` `nodata` takes precedence) and never leaks `Content-Type` on `204`/`304`. Legacy `format=sc3ml` is omitted.

## Consequences

- `crust-fdsnws` serves full ObsPy-compliant `level=response` catalogs with O(1) per-request memory and 10x–50x response deduplication without breaking real-time `crust-inventory` consumers.
- When `kroniz-utab/crustcomp#22` settles an optional upstream response reader, `StationCache` can adopt it transparently behind the internal cache loader.
