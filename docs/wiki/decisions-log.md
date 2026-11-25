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
