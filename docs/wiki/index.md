# SeedCrust Progress Wiki

Index of Chief-of-Staff engineering records, decisions, subsystem audits, and primary-source research notes for `seedcrust` (anchored at `seedcrust@836ef62` and `crustcomp-bench@9dea782` as of 2026-11-25).

---

## Decisions & Process

- [decisions-log.md](decisions-log.md) — Dated governance, branching, triage, and architecture decisions recorded on 2026-11-25 (PR `#22`/`#23`, `#24`–`#29`, `fix/test-bench-findings`).

## Subsystems & Issues

- [observability-tracing.md](observability-tracing.md) — Dated audit for `#29` as of `seedcrust@836ef62` covering `tracing_subscriber` gaps, `crust_plugin_sdk::log_structured` / supervisor log routing, and CLI vs daemon output separation.
- [streaming-protocol-backfill.md](streaming-protocol-backfill.md) — Dated root-cause reanalysis for `#25`–`#26` as of `seedcrust@836ef62` covering multi-station `FETCH`/`DATA` cursor stalls, protocol edge cases, and SHM overrun backfill bugs.
- [storage-io-and-latency.md](storage-io-and-latency.md) — Dated root-cause reanalysis for `#27`–`#28` as of `seedcrust@836ef62` covering exact Write I/O decomposition, `fdatasync`/`msync(MS_SYNC)` writeback stalls, `p99` tail latency, and shutdown tail loss.

## Research Notes

- [2026-11-25-tohoku-bench-and-memmap2.md](../research/2026-11-25-tohoku-bench-and-memmap2.md) — Primary-source synthesis of `crustcomp-bench@9dea782` Tohoku 2011 benchmark methodology and campaign results, `seedcrust@836ef62` `Cargo.lock` crate versions, and `memmap2 0.9.12` / Linux `msync(2)` writeback semantics.
- [2026-11-26-write-io-amplification-and-sync-analysis.md](../research/2026-11-26-write-io-amplification-and-sync-analysis.md) — Dated 2026-11-26 synthesis of the 12 post-fix `crustcomp-bench` campaigns, the 5 stress `FAIL_INTEGRITY` trials, disk-backed SHM vs `tmpfs`, `fdatasync`/`sync_file_range(WRITE)` probes, and `fix/IO-disk-improvement` fixes.
