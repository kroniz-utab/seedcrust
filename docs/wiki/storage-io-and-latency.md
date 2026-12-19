# Storage I/O & Latency (`#27`, `#28`)

Dated root-cause reanalysis of write amplification, sync storms, tail latency, and shutdown data loss as of 2026-11-25 (`seedcrust@836ef62`, `crustcomp-bench@9dea782`, and sibling `crustcomp` workspace).

---

## 1. Exact Write I/O Decomposition (`seedcrust@836ef62` vs. `crustcomp-bench@9dea782`)

Reanalysis on 2026-11-25 reconciled the `tohoku-2011` corpus (`5.44 MiB`, 11,141 records, 120 channels) against `crustcomp-bench@9dea782` Write I/O telemetry (`79.07-79.30 MiB` in stress `256m`-`1g`, `104.43-109.91 MiB` in stress `128m`, `109.35-110.35 MiB` in normal `20x`; note `footprint.py:383` reports KiB, so `113,000 KiB = 110.35 MiB`).

| Contributor | Source Location | Measured Write I/O | Share / Behaviour (2026-11-25) |
| :--- | :--- | :--- | :--- |
| Disk-backed `seedcrust-waveforms.shm` | `../crustcomp/crates/crust-ipc/src/shm.rs:167-241` | `17.06 MiB` startup prealloc (`mmap.fill(0)` + `mmap.flush()` + `sync_all()`) + `18.5-48.5 MiB` runtime ext4 writebacks | **45-62%** of total Write I/O; **MISSED** by `#27`/`#28` |
| `crustarc` sub-block `fdatasync` storm | `plugins/crustarc/src/config.rs:26`, `plugins/crustarc/src/stream.rs:237-248` | `38.87 MiB` (`111` batches x `~86.6` dirty FDs x `4 KiB` block writes) | Clean-FD `sync_data()` writes `0 B` (Probes `C1a`/`C2a` vs `C2-dirty100`) |
| `seedcrust` `RingBuffer::flush()` | `plugins/seedcrust/src/lib.rs:151-169`, `plugins/seedcrust/src/ringbuffer.rs:420-458` | `15.59 MiB` active vs `5.88 MiB` baseline (`2.66x`) | `ring.bin` sparse on startup (`4 KiB`, Probe `B1`); idle `flush()` writes `4 KiB/s` (Probe `B2`); 1s `msync(MS_SYNC)` under active appends triggers Linux 6.x large-folio re-writes |

### Key `crustarc` Sync Findings (2026-11-25)
- **Clean-FD `dirty: bool` alone saves `0.00 MiB`:** Probes `C1a`/`C2a` vs `C2-dirty100` established on 2026-11-25 that `sync_data()` on clean FDs writes `0 B`.
- **Coalescing checkpoint cadence cuts Write I/O:** Raising `state_interval` reduces `crustarc` Write I/O from `38.87 MiB` down to `10.21 MiB` (`state_interval=1000`) and `7.72 MiB` (`state_interval=2000`).
- **Two-phase write-before-sync:** Separating writes from `fdatasync` coalesces `jbd2` journal commits and yields a `2.44x` speedup (`17.24s -> 7.06s`).

---

## 2. Tail-Latency `p99` Mechanism (`#28`, 2026-11-25)

- **Observed gap in `crustcomp-bench@9dea782`:** `crustcomp-shm` normal-`20x` recorded `3,785.39 ms` `p99` latency versus `411.71 ms` in `crustcomp-slink`.
- **Shared ingress path:** Both stacks use the identical TCP `:18000` `replay-feeder probe` path as of `seedcrust@836ef62`.
- **Root-cause mechanism:** `RingBuffer::flush()` (`plugins/seedcrust/src/ringbuffer.rs:420-458`) holds `ring.write()` across `msync(MS_SYNC)`, which queues behind `17.06 MiB` ext4 SHM writebacks (Probe `T2` measured a `3,201.35 ms` stall). `crustcomp-slink` stress `128m_t1` exhibited the same `wb` spike (`7,845 ms` `p99`).

---

## 3. Shutdown Tail Loss (2026-11-25)

- **Supervisor grace timeout:** `STOP_GRACE_TIMEOUT = 3s` (`../crustcomp/bins/crustcomp/src/cmd_supervisor.rs:32`) kills `crustarc` while 41 dirty FDs stall under SSD contention (`~167-214 ms/FD`, exceeding `3s`).
- **Compounding `crustarc` issues (`plugins/crustarc/src/stream.rs:129-252`):** Missing wall-clock idle flush timer and an un-`biased;` `tokio::select!` loop compound shutdown tail loss as of `seedcrust@836ef62`.

---

## 4. Implementation & Verification (`fix/test-bench-findings`, 2026-11-25)

### Issue `#27` — `crustarc` Durability & Sync Coalescing
- **Implemented fixes (`plugins/crustarc/src/{archive.rs,stream.rs,config.rs,cli.rs}` and `plugins/crustarc/defaults.toml`):**
  - Added `dirty: bool` tracking and two-phase `flush_buffers` -> `sync_dirty` to separate writes from `fdatasync`.
  - Updated defaults to `DEFAULT_STATE_INTERVAL = 2000`, `sync_interval_secs = 10`, and `idle_flush_secs = 2`, with wall-clock idle flush/eviction.
  - Added `biased;` shutdown selection, `notify_one()` wakeup handling, graceful error-exit shutdown, and `mod_time` refresh on queue.
- **Regression coverage:** Added 9 new regression tests in `plugins/crustarc/tests/issue27_durability_tests.rs`.

### Issue `#28` — `seedcrust` Ringbuffer Flush & Tail-Latency Fixes
- **Implemented fixes (`plugins/seedcrust/src/{ringbuffer.rs,lib.rs}`):**
  - Added `last_flushed_write_pos` and `header_dirty` tracking with an idle no-op fast path.
  - Switched periodic flushes to non-blocking dirty-range `flush_async_range`, reserving `FLAG_CLEAN` + synchronous `mmap.flush()` for `graceful_shutdown()`.
  - **Code-review Must-Fix `MF4`:** Added stale `FLAG_CLEAN` power-loss guard at `write_pos` in `try_fast_walk`.
- **Test coverage:** Added 5 new regression/unit tests.

### Cross-Repository Follow-Up (`kroniz-utab/crustcomp#15`)
- Filed `kroniz-utab/crustcomp#15` for disk-backed SHM `mmap.flush()`+`sync_all()` / `tmpfs` placement, zero-slack reader overrun cursor reset, and configurable `STOP_GRACE_TIMEOUT`.

---

## 5. Post-Fix Campaign Reanalysis & Remediation (`fix/IO-disk-improvement`, 2026-11-26)

Reanalysis on 2026-11-26 across all 12 post-fix `crustcomp-bench@9dea782` campaigns (`seedcrust@1fbdecf`, `crustcomp@398d39c`) established why disk Write I/O remained `5.7x–11.3x` higher than SeisComP (`61.8–143.6 MiB`) and why 5 of 144 stress trials failed integrity parity:

1. **`seedcrust` never wired `crustcomp@edc0549` (`CrustRoot::shm_dir()` / `ensure_shm_dir()`):** All three plugins (`seedcrust`, `crustarc`, `crust-watcher`) still defaulted to `var/run/seedcrust-waveforms.shm` on ext4, driving `17–68 MiB` of disk writebacks and the `128m` stress cliff across both `crustcomp-shm` and `crustcomp-slink`. *(Supersedes the earlier assumption that `crustcomp#15` alone switched runtime SHM to `tmpfs`.)*
2. **`state_interval = 100` in `crustcomp-bench` (`configs.py:189`) triggered a serialized `fdatasync()` storm:** Every `100` packets forced ~88–100 sequential `fdatasync()` calls (`43.52 MiB`, `13.511s` in host probe `task-110`), saturating the DRAM-less SATA SSD (`MidasForce SSD`) and stalling single checkpoints for `> 8–10s` (causing all 5 stress `FAIL_INTEGRITY` runs to stall on exact multiples of `100`).
3. **`crust-recordstream` never wired `crustcomp@71d6f56` (`ShmRingReader::with_overrun_headroom`):** `OverrunGap` still reset with zero headroom (`bf = 1..2` across stress SHM trials).

### Implemented Remediation (`fix/IO-disk-improvement`, 2026-11-26)
- **Primary research note:** [2026-11-26-write-io-amplification-and-sync-analysis.md](../research/2026-11-26-write-io-amplification-and-sync-analysis.md).
- **SHM `tmpfs` wiring (`plugins/{seedcrust,crustarc,crust-watcher}`):** Wired `CrustRoot::ensure_shm_dir()`, `CrustRoot::shm_dir()`, and `resolve_shm_uri()`, with deprecation-logged fallback from legacy `var/run/seedcrust-waveforms.shm` when absent.
- **`SyncMode::Periodic` + 3-phase `sync_file_range(WRITE)` (`plugins/crustarc`):** Added `SyncMode` (`Periodic` default, `Strict`, `Buffered`) and `prefetch_writeback_dirty()` (`libc::sync_file_range(fd, 0, 0, SYNC_FILE_RANGE_WRITE)`), cutting 120-ch / `11,141`-record disk write amplification from `43.52 MiB` / `13.511s` to `5.62 MiB` / `0.066s` while preserving strict state-after-sync ordering.
- **Overrun headroom + Ringbuffer polish (`crates/crust-recordstream`, `plugins/seedcrust`):** Wired auto overrun headroom `(slot_count / 4).min(256)` on rings `>= 16` slots, cleared stale post-backfill `lookahead`, scoped `RingBuffer::graceful_shutdown()` flush to `RING_HEADER_SIZE..write_pos`, and removed the redundant Linux `msync(MS_ASYNC)` periodic `ring.write()` lock task.

---

## 5. Stop sync budget (`#147`)

- **Problem:** after a restart, every stop rewrites already-allocated tail blocks in `HashMap` order. On a busy HDD that is ~2,900 seek-bound writes, and the stop outlived the 15 s Supervisor grace (up to 21 s measured).
- **Fix (`plugins/crustarc/src/{archive.rs,stream.rs}`):** once the stop flag is seen, the pool workers skip every file not started within `STOP_SYNC_BUDGET` (8 s, one clock shared by the checkpoint and `shutdown()`). `sync_files_concurrently` returns `StopBudgetExceeded { unsynced }`, the files stay dirty, and the exit path logs one warning and exits 0. A reload has no deadline.
- **Consequence:** an out-of-budget stop does not advance the State File, so the next start re-reads at most one checkpoint interval from the ring. Without `initial_overlap_secs` (`-Fi`) those records are written twice, exactly as after a SIGKILL today.
- **Rejected:** skipping the prefetch pass (3x slower), raising the grace (no measured bound), sorting by physical offset (ext4-specific, unbounded).
