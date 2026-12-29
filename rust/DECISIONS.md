# Architectural Decision Records Index

All accepted Architectural Decision Records for the SeedCrust Marketplace live in `docs/adr/` (per `docs/agents/domain.md`):

- [ADR-0001](../docs/adr/0001-owned-crust-mseed-and-canonical-sourceid.md) — Owned pure-Rust `crust-mseed` and canonical `SourceId` (`accepted`)
- [ADR-0002](../docs/adr/0002-crust-watcher-json-api-and-monitoring-contract.md) — `crust-watcher` JSON-only monitoring API and ingestion contract (`accepted`)
- [ADR-0003](../docs/adr/0003-dual-version-seedlink-protocol-and-auth-scope.md) — Dual-version SeedLink protocol surface (`crust-slink-proto`), auth, and scope enforcement (`accepted`)
- [ADR-0004](../docs/adr/0004-seedcrust-ringbuffer-shm-egress-and-drivers.md) — `seedcrust` unified persistent Ringbuffer, `shm://` egress, and internal `Driver` architecture (`accepted`)
- [ADR-0005](../docs/adr/0005-crustarc-slarchive-parity-and-dual-ingestion.md) — `crustarc` `slarchive` parity, dual ingestion, and state recovery contract (`accepted`)
- [ADR-0006](../docs/adr/0006-marketplace-workspace-recordstream-and-waves.md) — Marketplace workspace layout, `crust-recordstream`, SDK wiring, and implementation waves (`accepted`)
- [ADR-0007](../docs/adr/0007-crust-fdsnws-plugin-config-auth-and-bundles.md) — `crust-fdsnws` Plugin topology, TOML configuration, shared `crust-auth`, and `webservices`/`full` Bundles (`accepted`)
- [ADR-0008](../docs/adr/0008-pluggable-sql-availability-index-and-hot-cold-dataselect.md) — Pluggable SQL `AvailabilityIndexDriver`, `fdsnws-availability` v1.0, and hot-cold `fdsnws-dataselect` v1.1 (`accepted`)
- [ADR-0009](../docs/adr/0009-stationxml-response-cache-and-streaming-serialization.md) — Two-tier `StationCache` (`rkyv`) and O(1)-memory StationXML 1.2 streaming (`accepted`)
- [ADR-0010](../docs/adr/0010-event-driver-sql-quakeml-catalog.md) — `EventDriver` trait, pluggable SQL QuakeML 1.2 catalog, and `fdsnws-event` v1.2 (`accepted`)
- [ADR-0011](../docs/adr/0011-fdsnws-http-compliance-wadl-ui-and-e2e-verification.md) — FDSNWS HTTP compliance, ObsPy-hardened WADL, embedded builder UI, and two-tier verification (`accepted`)
- [ADR-0012](../docs/adr/0012-span-snapshot-bounded-staleness.md) — Span Snapshot with bounded staleness (`accepted`)
- [ADR-0013](../docs/adr/0013-crustarc-utc-date-retention-and-passive-purge.md) — `crustarc` UTC-date retention and paced purge (`accepted`)
- [ADR-0014](../docs/adr/0014-segmented-ringbuffer-storage.md) — Segmented Ringbuffer storage (`accepted`)
