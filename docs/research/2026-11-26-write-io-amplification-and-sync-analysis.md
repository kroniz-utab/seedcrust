# Write I/O Amplification, Sub-Block `fdatasync` Stalls, and Stress Integrity Analysis (`2026-11-26`)

Primary-source root-cause synthesis as of 2026-11-26 across `/home/utabdev/seis-project/crustcomp-bench` (`crustcomp-bench@9dea782`, 12 post-fix campaign JSON/telemetry/log bundles), `/home/utabdev/seis-project/reports/crustcomp-seedcrust-report-en.docx`, `/home/utabdev/seis-project/crustcomp` (`crustcomp@398d39c`, commits `edc0549` and `71d6f56`), `seedcrust` (`seedcrust@1fbdecf`), legacy SeisComP reference sources (`reference/seedlink`), and empirical host SSD (`MidasForce SSD`, ext4/LVM, Linux kernel `dirty_ratio=20`, `dirty_background_ratio=10`, `dirty_expire_centisecs=3000`) measurements.

---

## 1. Post-Fix Benchmark Results Across 12 Campaigns (`crustcomp-bench`)

Even after PR `#30` (`fix/test-bench-findings`), all 12 post-fix campaigns in `/home/utabdev/seis-project/crustcomp-bench/results/` show CrustComP beating SeisComP v7.5.0 on memory (~0.44x–0.69x), CPU (~0.40x–0.63x), startup latency (~3.5x faster), and stress `p99` (~0.24x–0.45x), **except on two defects**:

1. **Physical Disk Write I/O (`5.68x–11.3x` vs. `seiscomp-acqui`):**
   - `tohoku-2011-normal-20x-v2` (`11,141` records = `5.44 MiB` raw, 120 ch): `crustcomp-shm` `88.10 MiB` (`18,099 WIOs`), `crustcomp-slink` `88.10 MiB` (`8.37x` vs `seiscomp-acqui` `10.53 MiB`).
   - `tohoku-2011-stress-v2`: `61.73–61.83 MiB` at `256m–1g` (`7.29x` vs `8.48 MiB`), spiking to `95.59 MiB` (`crustcomp-shm`) and `94.98 MiB` (`crustcomp-slink`) at `128m` (`11.27x`).
   - `kamchatka-2025-normal-20x` / `kamchatka-2025-stress` (`16,370` records = `7.99 MiB` raw): `82.76–82.98 MiB` at `256m–1g`, spiking to `139.3–143.6 MiB` at `128m` (vs `seiscomp-acqui` `14.56 MiB`).
   - **Crucial signal:** `crustcomp-shm` and `crustcomp-slink` produce almost identical Write I/O (`88.10` vs `88.10 MiB`, `61.83` vs `61.83 MiB`), proving both stacks run the exact same disk-backed SHM writer in `seedcrust` AND the exact same `crustarc` `state_interval=100` flush loop.

2. **5 Stress `FAIL_INTEGRITY` Trials (out of 144 CrustComP stress trials) & Chained SHM Backfills:**
   - Every `crustcomp-shm` stress trial experienced `1–2` `shm_backfill_events`.
   - The 5 failed stress trials (`outcome=FAIL_INTEGRITY`, `downstream_completeness=true`, `monitor_liveness=true`, `0` OOM kills):
     - `tohoku-2011-stress-v2` `crustcomp-slink 256m t3`: `200 / 11,141` records (`drain=14,928.53 ms`).
     - `illapel-2015-stress` `crustcomp-slink 128m t2`: `6,700 / 12,154` records (`drain=11,053.98 ms`).
     - `chiapas-2017-stress` `crustcomp-slink 256m t3`: `5,800 / 13,878` records (`drain=13,507.31 ms`).
     - `puebla-2017-stress` `crustcomp-shm 1g t3`: `11,400 / 12,719` records (`bf=2`, `drain=24,583.53 ms`; `docker.log`: `did not exit within 10s grace timeout; sending SIGKILL`).
     - `kamchatka-2025-stress` `crustcomp-shm 512m t2`: `200 / 16,370` records (`bf=1`, `drain=16,364.12 ms`).
   - **Every single shortfall halted on an exact multiple of 100 (`state_interval = 100`)!**

---

## 2. Telemetry & Code-Level Root Causes

### Root Cause #1 — Disk-Backed `seedcrust-waveforms.shm` (`17–68 MiB` Wasted Write I/O + `128m` Cliff)
- Sibling `crustcomp` commit `edc0549` implemented `CrustRoot::shm_dir()` / `CrustRoot::ensure_shm_dir()` (`crates/crust-config/src/root.rs:219-298`, auto-selecting `/dev/shm/crustcomp-<uid>-<fnv1a64>` validated with `O_NOFOLLOW | O_DIRECTORY | fstatfs(TMPFS_MAGIC)`) and `crust_ipc::resolve_shm_uri()` (`crates/crust-ipc/src/shm.rs:35-49`), **but `seedcrust@1fbdecf` never wired them in**:
  - `plugins/seedcrust/src/config.rs:32-38` hardcodes `root.var_run_dir().join("seedcrust-waveforms.shm")`.
  - `plugins/crustarc/defaults.toml:13` and `plugins/crustarc/src/config.rs:95,171` default `shm_path` to `"var/run/seedcrust-waveforms.shm"`.
  - `plugins/crust-watcher/src/runtime.rs:167` hardcodes `root.var_run_dir().join("seedcrust-waveforms.shm")`.
- With `slot_count = 4096` and `slot_data_capacity = 4352` (`slot_stride = 4368 B`, `expected_shm_len = 17,891,392 B = 17.06 MiB`):
  - Every `512 B` record dirties `1–2` full `4 KiB` pages (`4–8 KiB`).
  - `tohoku-2011` (`11,141` packets) wraps the `4096`-slot ring `2.72x`; `kamchatka-2025` (`16,370` packets) wraps `4.00x`.
  - Under `normal-20x` (`~65 s > vm.dirty_expire_centisecs = 30 s`) and `128m` stress (`vm.dirty_background_ratio = 10% = 12.8 MiB` inside the container cgroup), Linux VM writeback flushes the `17.06 MiB` `MAP_SHARED` file repeatedly to ext4:
    - Confirmed in `tohoku-2011-normal-20x-v2` `telemetry.jsonl`: `w` jumps by `+20.39 MiB` at `t=28s` and `+20.52 MiB` at `t=54s` (`memory_stat.shmem = 0`, `file_dirty` builds on disk).
    - Confirmed in `tohoku-2011-stress-v2` `128m`: `w` jumps `+37 MiB` at `t=3s` and `+29 MiB` at `t=6s` (total `95.6 MiB` vs `61.8 MiB` at `256m–1g`).
  - Moving `seedcrust-waveforms.shm` onto `tmpfs` (`CrustRoot::ensure_shm_dir()`) reduces its physical disk Write I/O to **`0.00 MiB`** (`shmem` pages are never flushed to block storage).

### Root Cause #2 — `crustarc` Per-`state_interval` Sub-Block `fdatasync()` Storm & `jbd2` SSD Stalls
- `crustcomp-bench` (`bench/build/configs.py:189`) configures `crustarc.toml` with `state_interval = 100` and `buffer_blocks = 100`.
- In `plugins/crustarc/src/stream.rs:326-342`, every `100` packets calls `flush_and_save_state()` -> `archives.flush_all(true)` -> writes one `512 B` record to ~85–100 open SDS FDs and calls `file.sync_data()` (`fdatasync(2)`) sequentially (Queue Depth = 1) on every dirty FD (`plugins/crustarc/src/archive.rs:625-645`).
- **Amplification math (`11,141` records, `120` channels, `state_interval = 100`):**
  - `111` batches × `~88` dirty FDs ≈ `~9,770–11,141` `fdatasync()` calls + `~18,000 WIOs`.
  - Writing `512 B` and calling `fdatasync()` on ext4 (`4 KiB` filesystem blocks) forces an **8x sub-block write amplification** (`4096 / 512 = 8`) plus a serialized `jbd2` journal commit per FD -> `~38–44 MiB` of disk writes.
- **Why 5 stress trials failed at exact multiples of 100 (`200`, `5800`, `6700`, `11400`):**
  - Telemetry from `tohoku-2011-stress-v2/crustcomp-slink_stress_256m_tohoku-2011_t3`:
    - At `+2.68s`, `file_dirty = 23.15 MiB` (SHM + ringbuffer) flushed onto the host DRAM-less SATA SSD (`MidasForce SSD 2`, `mq-deadline`, `wbt_lat_usec=2000`).
    - Immediately afterward, `crustarc` was only at `w = 0.12 MiB` (2 batches = `200` records); from `+8.76s` to `+16.66s` (`8+` seconds), `wios` crawled at `~12–18 WIOs/s` (`~16–20 KiB/s`) as each serialized `fdatasync()` stalled on SSD writeback contention, triggering `orchestrator.py:339` `stall_timeout_secs = 8.0` (`_wait_for_archiver_drain` saw `cur_count == 200` unchanged for 8s) and `STOP_GRACE_TIMEOUT = 10s` `SIGKILL` (observed directly in `puebla-2017-stress/..._t3/logs/docker.log`: `did not exit within 10s grace timeout; sending SIGKILL`).
- **SeisComP Reference Primary-Source Contrast (`reference/seedlink`):**
  - `slarchive` (`reference/seedlink/apps/3rd-party/slarchive/src/slarchive.c:125-152` and `dsarchive.c:424,454`) buffers `1000 × 512 B` per stream (`DS_BUFSIZE = 512,000 B`) and issues plain `write(2)` with **zero** `fsync`/`fdatasync`/`O_SYNC` calls; `slarchive.py:69` sets `-x "<path>.seq:1000000"`, and `libslink/statefile.c:28-75` overwrites the state file in place without `fsync`.
  - `seedlink` (`reference/seedlink/apps/seedlink/iosystem.cc:553-561,1843-1851`) writes contiguous 512 B records (`0 B` slot overhead) via plain `write(2)` with **zero** `fsync`/`fdatasync`/`msync` calls.

### Root Cause #3 — `crust-recordstream` Missing `overrun_headroom` & Stale `lookahead`
- Sibling `crustcomp` commit `71d6f56` added `ShmRingReader::with_overrun_headroom(slots)` and `seek_to_head()` (`crates/crust-ipc/src/shm.rs:401-449`), **but `crates/crust-recordstream/src/client.rs:281,301` still called `ShmRingReader::open(path)` with `overrun_headroom = 0`**.
- With `overrun_headroom = 0`, resetting `next_seq = head - slot_count` while `seedcrust` continues writing causes an immediate second `OverrunGap` (`bf = 2` observed in most `crustcomp-shm` stress runs), and `step_shm_backfill` did not prune stale `shm.lookahead` entries already superseded by backfill `last_seq`.

### Root Cause #4 — `seedcrust` `RingBuffer` (`ring.bin`) Flush & Shutdown Polish
- `ring.bin` (`552 B` aligned slot per `512 B` record = `5.86 MiB` for `11,141` records, `1.08x` raw) is already efficient sequentially.
- Two remaining inefficiencies:
  1. On Linux `>= 2.6.19`, `msync(MS_ASYNC)` is a kernel no-op, yet `plugins/seedcrust/src/lib.rs:148-177` spawned a 1s periodic task acquiring exclusive `ring.write()` just to call `flush_async_range`.
  2. `RingBuffer::graceful_shutdown()` (`plugins/seedcrust/src/ringbuffer.rs:509`) called `self.mmap.flush()` across the entire `64–256 MiB` mapping instead of only `RING_HEADER_SIZE..write_pos`.

---

## 3. Empirical Host SSD Probe Results (`MidasForce SSD`, ext4/LVM)

Measured directly on this host (`120` files × `11,141 × 512 B` records = `5.44 MiB` raw, reading `/proc/self/io` `write_bytes` delta):

| Mode | Wall Time | `fdatasync` / `syncfs` Calls | `wchar` | Physical `write_bytes` | Ratio vs Raw (`5.44 MiB`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 1. Pre-fix (`state_interval=100`, sequential `fdatasync`) | `13.511 s` | `11,141` | `5.44 MiB` | `43.52 MiB` | **8.00x** |
| 2. Current (`state_interval=2000`, sequential `fdatasync`) | `1.124 s` | `720` | `5.44 MiB` | `7.81 MiB` | `1.44x` |
| 3. 3-phase `sync_file_range(WRITE)` + `fdatasync` (`si=2000`) | **`0.100 s`** | `720` | `5.44 MiB` | `7.81 MiB` | `1.44x` (**11.2x faster** than #2) |
| 4. `write_all` + `fdatasync` at end | `0.206 s` | `120` | `5.44 MiB` | `5.62 MiB` | `1.03x` |
| 5. `write_all` on `si=100` + 3-phase `sync_file_range(WRITE)` + `fdatasync` at periodic/end (`SyncMode::Periodic`) | **`0.066 s`** | `120` | `5.44 MiB` | **`5.62 MiB`** | **`1.03x` (204x faster, 7.7x less I/O than #1)** |
| 6. `write_all` + `syncfs` at end | `0.097 s` | `1` | `5.44 MiB` | `5.62 MiB` | `1.03x` |
| 7. Buffered (`slarchive` parity, 0 `fdatasync`) | `0.026 s` | `0` | `5.44 MiB` | `5.62 MiB` | `1.03x` |

---

## 4. Architecture of Implemented Fixes (`fix/IO-disk-improvement`)

1. **SHM `tmpfs` Wiring (`plugins/{seedcrust,crustarc,crust-watcher}`):**
   - `seedcrust`: `SeedcrustConfig::shm_path` / `ensure_shm_path` resolves empty and logical names via `CrustRoot::ensure_shm_dir()` + `crust_ipc::resolve_shm_uri()` (`/dev/shm/crustcomp-<uid>-<hash>/seedcrust-waveforms.shm` on Linux `tmpfs`).
   - `crustarc` & `crust-watcher`: default `shm_path = ""` resolves via `CrustRoot::shm_dir()`; legacy `"var/run/seedcrust-waveforms.shm"` retains a deprecation-logged fallback to `CrustRoot::shm_dir()` when the legacy file does not exist and the `tmpfs` ring exists.
2. **`crustarc` `SyncMode` & 3-Phase `sync_file_range(WRITE)` Flush (`plugins/crustarc`):**
   - Added `SyncMode` (`Periodic` default, `Strict`, `Buffered`), `[sync_mode]` TOML key, and `--sync-mode` CLI flag.
   - `Periodic` decouples `state_interval` buffer flushing (`archives.flush_buffers()` to OS page cache, zero `fdatasync`) from `sync_interval_secs` / `idle_flush_secs` / shutdown 3-phase sync + `state_file` persistence, preserving strict power-loss durability (`crustarc.state` never advances ahead of synced archive FDs) even when callers set `state_interval = 100`.
   - Added Phase 2 `prefetch_writeback_dirty()` (`libc::sync_file_range(..., 0, 0, libc::SYNC_FILE_RANGE_WRITE)`) across all dirty FDs and archive targets prior to Phase 3 `sync_data()`, cutting sync wall-clock time `~11x` on ext4/SATA SSD.
3. **`crust-recordstream` Overrun Headroom (`crates/crust-recordstream/src/client.rs`):**
   - Added `RecordStreamConfig::shm_overrun_headroom` (`None` = auto `(slot_count / 4).min(256)` for rings `>= 16` slots) wired through `ShmRingReader::with_overrun_headroom(...)`, plus post-backfill stale `shm.lookahead` pruning.
4. **`seedcrust` `RingBuffer` Polish (`plugins/seedcrust/src/{lib.rs,ringbuffer.rs}`):**
   - Scoped `graceful_shutdown()` flush to `RING_HEADER_SIZE..write_pos` (capped at `data_capacity`), and omitted the redundant Linux `msync(MS_ASYNC)` periodic `ring.write()` lock task.
