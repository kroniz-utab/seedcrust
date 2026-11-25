# Streaming Protocol & Backfill (`#25`, `#26`)

Dated root-cause reanalysis of SeedLink protocol backfill and SHM overrun recovery as of 2026-11-25 (`seedcrust@836ef62`, `crustcomp-bench@9dea782`, and sibling `crustcomp` workspace).

---

## 1. Issue `#25` — Multi-Station `FETCH` / `DATA` Cursor Stall & Protocol Gaps (`seedcrust@836ef62`)

### Verdict (2026-11-25)
- **Primary root cause:** Confirmed **TRUE** as the primary cause of the `crustcomp-shm` `0/12` stress-campaign failure recorded in `crustcomp-bench@9dea782`, but **PARTIAL** in scope.
- **Core mechanism (`plugins/seedcrust/src/server.rs:544-612, 779-907`):** `seen_seq_for_slot` combined with an early prior-match `break;` stalls higher-index slot cursors and returns `DrainResult::CaughtUp` into an unwakeable `ServerPhase::Fetching` `tokio::select!` loop.

### Minimised Diagnostic Probes (2026-11-25)
- `diag_1a`: Deadlock reproduced with 2 records across multi-slot fetch.
- `diag_1b`: Deadlock reproduced on exact multiples of 64 records.
- `diag_1c`: Deadlock reproduced on SeedLink v3 multi-station `FETCH`.

### Additional Missed Bugs in `plugins/seedcrust` (`seedcrust@836ef62`)
1. **`end_time` premature slot termination (`diag_1d`):** `plugins/seedcrust/src/server.rs:860-865` terminates slot draining prematurely on `end_time` boundaries.
2. **Bare v3 `FETCH` starting at `next_seq` (`diag_1e`):** `plugins/seedcrust/src/server.rs:753-759` starts bare SeedLink v3 `FETCH` commands at `next_seq` rather than the expected ring position.
3. **Mixed v3 `FETCH` + `DATA` handling:** `crates/crust-slink-proto/src/state_machine.rs:673` mishandles mixed v3 `FETCH` and `DATA` transitions.
4. **Empty `fetch_only` returning `CaughtUp`:** `plugins/seedcrust/src/server.rs:819-824` returns `DrainResult::CaughtUp` when `fetch_only` is empty.
5. **24-bit `FETCH 000000` ambiguity:** `plugins/seedcrust/src/ringbuffer.rs:378-382` exhibits 24-bit sequence wraparound/zero ambiguity on `FETCH 000000`.
6. **Live multi-slot `DATA` re-scan amplification:** Live multi-slot `DATA` delivery re-scans earlier slots unnecessarily as of `seedcrust@836ef62`.

---

## 2. Issue `#26` — SHM Overrun Backfill & `crustarc` Stream Gaps (`seedcrust@836ef62`)

### Verdict (2026-11-25)
- **Root cause:** Confirmed **TRUE** (corroborated on 2026-11-25 by `crustcomp-bench@9dea782` `128m_t3` `crustarc.state` persisting `CU_ANWB 8301` with only 100 records archived), but **PARTIAL** in scope.
- **Primary locations:** `crates/crust-recordstream/src/client.rs:411-539` and `plugins/crustarc/src/stream.rs:129-260`.

### Six Missed SHM-Backfill Bugs Surfaced (2026-11-25)
1. **Infinite spurious `OverrunGap` thrashing (`diag_2e`):** `ShmRingReader::try_read` (`../crustcomp/crates/crust-ipc/src/shm.rs:355-361`) resets `next_seq = head - cap` with zero slack, causing every new SHM arrival after backfill to re-trigger `OverrunGap`.
2. **Non-cancel-safe `tokio::select!` (`diag_2c`):** Stack-local `gap_info` is lost when `crustarc` cancels `next_record()` upon receiving control events in `tokio::select!`.
3. **Silent gap loss on premature `UnexpectedEof`:** `crates/crust-recordstream/src/client.rs:524-526` silently drops remaining gap ranges when `UnexpectedEof` occurs mid-backfill.
4. **Unbounded RAM buffering in `recovered` / `pending_backfill`:** `crates/crust-recordstream/src/client.rs:499-537` buffers recovered records in RAM, risking OOM under `128m`/`256m` memory caps unless streamed lazily via `backfill_conn` in `TransportState::Shm`.
5. **Zero retry/backoff and ungraceful abort:** `plugins/crustarc/src/stream.rs:213, 256` performs no retry/backoff on backfill error and aborts ungracefully, skipping `archives.shutdown()`.
6. **Startup gap, unfiltered `shm://`, and sequence width mismatch:**
   - Startup `StateFile -> SHM` gap is never backfilled (`diag_2f`).
   - `shm://` streams are unfiltered (`diag_2g`).
   - `crates/crust-recordstream/src/client.rs:508` mixes 24-bit SeedLink v3 backfill sequence numbers with 64-bit SHM `last_seq`.

---

## 3. Implementation & Verification (`fix/test-bench-findings`, 2026-11-25)

### Issue `#25` — Protocol & Ringbuffer Fixes
- **Implemented fixes:**
  - `crates/crust-slink-proto/src/state_machine.rs`: Fixed mixed SeedLink v3 `FETCH` + `DATA` state transitions.
  - `plugins/seedcrust/src/server.rs`: Resolved multi-station `FETCH`/`DATA` cursor stall, `end_time` premature slot termination, bare v3 `FETCH` start position (`next_seq`), empty `fetch_only` returning `DrainResult::CaughtUp`, and live multi-slot `DATA` re-scan amplification.
  - `plugins/seedcrust/src/ringbuffer.rs`: Fixed 24-bit `FETCH 000000` sequence wraparound/zero ambiguity.
- **Regression coverage:** Added regression tests across `crates/crust-slink-proto/tests/proto_tests.rs`, `plugins/seedcrust/tests/seedcrust_protocol.rs`, and `plugins/seedcrust/src/ringbuffer.rs`.

### Issue `#26` — SHM Overrun Backfill Fixes
- **Implemented fixes (`crates/crust-recordstream/src/client.rs`):**
  - Replaced unbounded RAM buffering with lazy O(1) `ShmBackfillState` streaming.
  - Deferred checkpointing until record yield so `tokio::select!` cancellation does not drop gap state (cancel-safe `next_record()`).
  - Added a zero-slack `OverrunGap` probe guard to stop post-backfill `OverrunGap` thrashing.
  - Added `UnexpectedEof` backoff retry to preserve remaining gap ranges across transient disconnects.
  - Implemented startup `StateFile -> SHM` gap backfill, `ShmStreamFilter` for `shm://` streams, v3 24-bit wraparound sequence reconstruction, and structured `OverrunGap`/backfill `tracing` logs.
- **Test coverage:** Added 10 new integration tests and 2 new unit tests.

### Code-Review Must-Fix Resolutions (`MF1`–`MF3`, 2026-11-25)
- **`MF1`:** Added dialup wildcard `!self.dialup` overlap guard.
- **`MF2`:** Enforced unconditional `OverrunGap` probe when `watermark == None`.
- **`MF3`:** Added `if matched` guard in `apply_state_file`.
