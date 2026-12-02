# SeedCrust Progress Wiki

Index of Chief-of-Staff engineering records, decisions, subsystem audits, and primary-source research notes for `seedcrust` (anchored at `seedcrust@836ef62` and `crustcomp-bench@9dea782` as of 2026-11-25).

---

## Decisions & Process

- [decisions-log.md](decisions-log.md) — Dated governance, branching, triage, and architecture decisions recorded on 2026-11-25..2026-11-26 (PR `#22`/`#23`, `#24`–`#29`, `fix/test-bench-findings`, `fix/IO-disk-improvement` `#41`, and `crust-fdsnws` Wave F1–F6 `#32`–`#48`).

## Subsystems & Issues

- [observability-tracing.md](observability-tracing.md) — Dated audit for `#29` as of `seedcrust@836ef62` covering `tracing_subscriber` gaps, `crust_plugin_sdk::log_structured` / supervisor log routing, and CLI vs daemon output separation.
- [streaming-protocol-backfill.md](streaming-protocol-backfill.md) — Dated root-cause reanalysis for `#25`–`#26` as of `seedcrust@836ef62` covering multi-station `FETCH`/`DATA` cursor stalls, protocol edge cases, and SHM overrun backfill bugs.
- [storage-io-and-latency.md](storage-io-and-latency.md) — Dated root-cause reanalysis for `#27`–`#28` as of `seedcrust@836ef62` covering exact Write I/O decomposition, `fdatasync`/`msync(MS_SYNC)` writeback stalls, `p99` tail latency, and shutdown tail loss.

## Research Notes

- [2026-11-25-tohoku-bench-and-memmap2.md](../research/2026-11-25-tohoku-bench-and-memmap2.md) — Primary-source synthesis of `crustcomp-bench@9dea782` Tohoku 2011 benchmark methodology and campaign results, `seedcrust@836ef62` `Cargo.lock` crate versions, and `memmap2 0.9.12` / Linux `msync(2)` writeback semantics.
- [2026-11-26-write-io-amplification-and-sync-analysis.md](../research/2026-11-26-write-io-amplification-and-sync-analysis.md) — Dated 2026-11-26 synthesis of the 12 post-fix `crustcomp-bench` campaigns, the 5 stress `FAIL_INTEGRITY` trials, disk-backed SHM vs `tmpfs`, `fdatasync`/`sync_file_range(WRITE)` probes, and `fix/IO-disk-improvement` fixes.
- [2026-11-26-fdsn-webservices-spec-and-architecture.md](../research/2026-11-26-fdsn-webservices-spec-and-architecture.md) : Primary-source specification, strict compliance contract, client compatibility pitfalls, and CrustComP/SeedCrust integration baseline for FDSN web services as of 2026-11-26 (`seedcrust@1fbdecf`, `crustcomp@398d39c`).
- [2026-11-26-fdsnws-archive-ringbuffer.md](../research/2026-11-26-fdsnws-archive-ringbuffer.md) : Primary-source investigation of `EarthScope/mseedindex` SQLite WAL indexing, incremental `SDS`/`BUD`/`DLOG` scanning, and `seedcrust` `ring.bin` concurrency invariants (`seedcrust@1fbdecf`, 2026-11-26).
- [2026-11-26-fdsnws-stationxml-response.md](../research/2026-11-26-fdsnws-stationxml-response.md) : Primary-source field audit of `crust-inventory` parsers (`crustcomp@398d39c`), StationXML 1.2 / ObsPy response requirements, and `quick-xml` 0.42 O(1)-memory streaming cache design (2026-11-26).
- [2026-11-26-fdsnws-rust-anything-inventory.md](../research/2026-11-26-fdsnws-rust-anything-inventory.md) : `rust-anything 3.3.0` AST inventory, dependency mapping, and two-tier oracle split for `SeisComP/main@44d0fb3` (branch `v7`) `apps/fdsnws/` (`seedcrust@1fbdecf`, 2026-11-26).
- [2026-11-26-seiscomp-fdsnws-source-audit.md](../research/2026-11-26-seiscomp-fdsnws-source-audit.md) : Line-level audit of `SeisComP/main@44d0fb3` (branch `v7`) `apps/fdsnws/` (`station.py`, `event.py`, `dataselect.py`, `availability.py`, `request.py`, `http.py`, `jwt.py`, `authresource.py`, `share/`, `test/`) documenting spec quirks and edge-case traps (`seedcrust@1fbdecf`, 2026-11-26).
