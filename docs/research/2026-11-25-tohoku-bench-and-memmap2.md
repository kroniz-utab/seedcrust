# Tohoku 2011 Benchmark Methodology, Campaign Results, and `memmap2` / `msync(2)` Semantics

This note records primary-source findings as of 2026-11-25 from `/home/utabdev/seis-project/crustcomp-bench` (`crustcomp-bench@9dea782`), `seedcrust/Cargo.lock` (`seedcrust@836ef62`), `memmap2 0.9.12` source, and Linux `msync(2)` writeback semantics.

---

## 1. `crustcomp-bench` Harness & Measurement Methodology (`crustcomp-bench@9dea782`)

### 1.1 Telemetry, Footprint, and Write I/O Accounting
- **Cgroup v2 I/O collection (`bench/telemetry/collector.py:29-46,164-166`):** `parse_io_stat` reads `<cgroup_dir>/io.stat`, skips device-mapper (`dm-*`) entries via `is_dm_device`, and sums `rbytes`, `wbytes`, `rios`, and `wios` across physical block devices.
- **Footprint aggregation (`bench/report/footprint.py:166,205`):** Peak write I/O (`io_wbytes`) is computed as `max(io_w)` across telemetry snapshots (`io.wbytes`) for the trial, and reported in KiB in campaign summaries.

### 1.2 Orchestration, Replay Feeder, and Latency Probe
- **Workload parameters (`bench/runner/orchestrator.py:377,509,592-608`):**
  - Telemetry sampling interval is `1.0` s for `normal` workloads and `0.25` s for `stress` workloads (`orchestrator.py:377`).
  - Default probe client count is `1` for `normal` and `16` for `stress` (`orchestrator.py:509`).
  - `crustcomp-bench/replay-feeder:latest` runs `probe` against `<sut_name>:18000` (SeedLink v3) with `--drain-timeout 60` and fetches emit timestamps from `http://<feeder_name>:18100/emit-log` (`orchestrator.py:592-608`).
- **End-to-end latency correlation (`feeder/src/probe.rs:137-167,281-304`):**
  - Each `probe` client records `recv_ns = monotonic_raw_ns()` upon receiving a 520-byte SeedLink v3 packet (`SL` header, skipping `SLINFO`), parses the 512-byte miniSEED FSDH payload (`&pkt_buf[8..520]`), and keys by `<stream_key>|<start_ns>` (plus occurrence suffix on duplicates) (`probe.rs:281-304`).
  - `correlate_latencies` computes `(recv_ns - emit_ns) / 1_000_000.0` in milliseconds and derives `p50_ms`, `p95_ms`, `p99_ms`, and `max_ms` (`probe.rs:137-167`).

### 1.3 Stack Profiles & 4-Assertion Parity Gate
- **Profile differences (`bench/build/configs.py:117-242`):**
  - `crustcomp-shm` configures `crustarc.toml` with `source = "shm"` (`shm_path = "var/run/seedcrust-waveforms.shm"`) and `crust-watcher.toml` with `endpoint = "shm:///opt/crustcomp/var/run/seedcrust-waveforms.shm"`.
  - `crustcomp-slink` configures both `crustarc.toml` and `crust-watcher.toml` to consume `slink://127.0.0.1:18000` (`source = "slink"`).
  - Both profiles set `seedcrust.toml` `[ringbuffer]` `size_bytes = 67108864` (64 MiB), `flush_interval_ms = 1000`, `[shm]` `slot_count = 4096`, `slot_data_capacity = 4352`, and `crustarc.toml` `state_format = "v2"`, `state_interval = 100`, `buffer_blocks = 100`.
- **Parity Gate (`bench/parity/gate.py:60-150`):** A trial receives `PASS` only if all four checks pass (and no OOM/timeout/error occurs):
  1. `sds_record_counts`: total 512-byte records in `archive_dir` match `expected_total` with no unaligned files or per-stream count mismatches.
  2. `sds_sha256_parity`: per-stream SDS file SHA-256 matches `expected_manifest`.
  3. `downstream_completeness`: `latency_summary["all_complete"]` is true, and for `normal` workloads `shm_backfill_events == 0`.
  4. `monitor_liveness`: monitor payload confirms all expected stations are live.

---

## 2. Tohoku 2011 Campaign Results (`crustcomp-bench@9dea782`)

### 2.1 `tohoku-2011-stress` (`results/tohoku-2011-stress/report.md`)

| Stack | Cap | Pass | OOM | Peak Mem (MiB) | CPU (ms) | Write I/O (KiB) | Throughput (rec/s) | p50 (ms) | p99 (ms) | Write I/O Ratio vs `seiscomp-acqui` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `crustcomp-shm` | `128m` | 0% | 0% | 50.12 | 6951.34 | 85208.00 | 678.62 | 1187.74 | 1881.92 | 9.80x |
| `crustcomp-shm` | `256m` | 0% | 0% | 49.54 | 7083.26 | 62712.00 | 681.73 | 1197.33 | 2465.79 | 7.22x |
| `crustcomp-shm` | `512m` | 0% | 0% | 48.54 | 6951.44 | 60892.00 | 706.20 | 1070.34 | 1885.51 | 7.01x |
| `crustcomp-shm` | `1g` | 0% | 0% | 49.21 | 6858.10 | 61228.00 | 680.38 | 1285.75 | 1924.73 | 7.04x |
| `crustcomp-slink` | `128m` | 67% | 0% | 45.15 | 7301.56 | 110720.00 | 514.65 | 1479.50 | 2776.24 | 12.73x |
| `crustcomp-slink` | `256m` | 100% | 0% | 45.43 | 7439.29 | 80988.00 | 455.07 | 1087.58 | 1498.44 | 9.32x |
| `crustcomp-slink` | `512m` | 100% | 0% | 46.27 | 7588.40 | 80984.00 | 466.53 | 2427.06 | 4263.60 | 9.32x |
| `crustcomp-slink` | `1g` | 67% | 0% | 44.80 | 7529.90 | 81024.00 | 409.39 | 1107.74 | 2295.27 | 9.32x |
| `seiscomp-acqui` | `128m` | 100% | 0% | 72.99 | 12811.27 | 8696.00 | 855.41 | 2266.96 | 4260.50 | 1.00x |
| `seiscomp-acqui` | `256m` | 100% | 0% | 72.43 | 12235.12 | 8688.00 | 861.28 | 2246.04 | 4288.56 | 1.00x |
| `seiscomp-acqui` | `512m` | 100% | 0% | 72.11 | 12125.21 | 8688.00 | 860.73 | 2231.41 | 4184.53 | 1.00x |
| `seiscomp-acqui` | `1g` | 100% | 0% | 72.34 | 13120.53 | 8696.00 | 851.07 | 2302.00 | 4373.19 | 1.00x |

- Every `crustcomp-shm` stress trial (`t1`–`t3` across `128m`, `256m`, `512m`, `1g`) failed with `outcome=FAIL_INTEGRITY` and `shm_backfill_events=0`.
- Two `crustcomp-slink` stress trials (`128m` `t2`, `1g` `t3`) also failed with `outcome=FAIL_INTEGRITY` and `shm_backfill_events=0`.

### 2.2 `tohoku-2011-normal-20x` (`results/tohoku-2011-normal-20x/report.md`)

| Stack | Cap | Pass | OOM | Peak Mem (MiB) | CPU (ms) | Write I/O (KiB) | Throughput (rec/s) | p50 (ms) | p95 (ms) | p99 (ms) | p99 Ratio vs `seiscomp-acqui` | Write I/O Ratio |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `crustcomp-shm` | `256m` | 100% | 0% | 43.67 | 11335.60 | 111972.00 | 136.90 | 0.81 | 709.69 | 3785.39 | 1503.42x | 10.75x |
| `crustcomp-slink` | `256m` | 100% | 0% | 42.01 | 14343.10 | 113000.00 | 134.81 | 0.89 | 2.84 | 411.71 | 163.52x | 10.85x |
| `seiscomp-acqui` | `256m` | 100% | 0% | 82.79 | 30200.22 | 10412.00 | 137.31 | 1.27 | 1.80 | 2.52 | 1.00x | 1.00x |

---

## 3. `seedcrust` Crate Versions (`seedcrust@836ef62` `Cargo.lock`)

| Crate | Exact Version in `Cargo.lock` |
| :--- | :--- |
| `memmap2` | `0.9.12` |
| `tokio` | `1.54.1` |
| `tracing` | `0.1.44` |
| `ring` | `0.17.14` |

---

## 4. `memmap2 0.9.12` and Linux `msync(2)` Writeback Semantics

- **Crate implementation (`memmap2-0.9.12/src/lib.rs:1210-1249`, `src/unix.rs:376-408`):**
  - `MmapMut::flush` and `MmapMut::flush_range` delegate to `MmapInner::flush(offset, len)`, which page-aligns the range and invokes `libc::msync(ptr, len, libc::MS_SYNC)` (`unix.rs:376-391`).
  - `MmapMut::flush_async` and `MmapMut::flush_async_range` delegate to `MmapInner::flush_async(offset, len)`, which page-aligns the range and invokes `libc::msync(ptr, len, libc::MS_ASYNC)` (`unix.rs:393-408`).
- **Linux `msync(2)` primary semantics:**
  - Since Linux 2.6.19, `MS_ASYNC` is a no-op because the kernel already tracks dirty memory-mapped pages in the page cache and schedules background writeback via pdflush/bdi-flush threads.
  - Only `MS_SYNC` (`flush` / `flush_range`) forces synchronous dirty-page writeback to backing storage and blocks the caller until I/O completes.
