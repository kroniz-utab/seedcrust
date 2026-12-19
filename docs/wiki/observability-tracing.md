# Observability & Tracing (`#29`)

Dated audit of structured logging and `tracing` instrumentation as of 2026-11-25 (`seedcrust@836ef62` and sibling `crustcomp` workspace).

---

## 1. Subscriber Initialization & Dependency State (`seedcrust@836ef62`)

- `seedcrust/Cargo.lock` pins `tracing = "0.1.44"`, while `tracing-subscriber` is absent from `Cargo.lock` as of `seedcrust@836ef62`.
- None of the three workspace binaries initialize a `tracing_subscriber` registry or layer as of `seedcrust@836ef62`:
  - `plugins/crustarc/src/main.rs`
  - `plugins/seedcrust/src/main.rs`
  - `plugins/crust-watcher/src/main.rs`
- Without an installed subscriber, all `tracing::*` events emitted in `seedcrust` are no-ops at runtime as of `seedcrust@836ef62`.

---

## 2. Sibling `crustcomp` SDK & Supervisor Log Routing

> Paths below are in the sibling `crustcomp` checkout (reference only). SeedCrust itself builds against the crates.io release of the SDK.

- `crust_plugin_sdk::log_structured` (`../crustcomp/crates/crust-plugin-sdk/src/lib.rs:205-220`) serializes JSON lines (`ts_unix`, `level`, `plugin`, `pid`, `msg`) to `stdout` and flushes.
- `Supervisor::spawn_plugin` (`../crustcomp/bins/crustcomp/src/cmd_supervisor.rs:1223-1264`) opens `$CRUSTCOMP_ROOT/var/log/<plugin>.log` in append mode and redirects both `stdout` and `stderr` of the spawned plugin process to that file.

---

## 3. Existing `tracing::*` Instrumentation Inventory (`seedcrust@836ef62`)

As of `seedcrust@836ef62`, 16 `tracing::*` macro call sites exist across three files:

| File | Call Sites | Macros Imported |
| :--- | ---: | :--- |
| `crates/crust-recordstream/src/client.rs` | 6 | `debug`, `info`, `warn` |
| `plugins/crustarc/src/stream.rs` | 7 | `debug`, `info`, `warn` |
| `plugins/crustarc/src/archive.rs` | 3 | `debug`, `warn` |

---

## 4. Identified Gaps & Constraints (`#29`, 2026-11-25)

1. **Zero instrumentation in `run_overrun_backfill`:** `crates/crust-recordstream/src/client.rs:461-539` contains zero `tracing` calls as of `seedcrust@836ef62`, leaving SHM overrun backfill transitions unobservable.
2. **Packet logging level mismatch:** `crustarc -p` (`plugins/crustarc/src/stream.rs:220-228`) logs incoming packets at `debug!`, which is dropped when running at the default `info` level.
3. **Strict Clippy lints in all plugin crates:** `plugins/crustarc/src/{lib,main}.rs`, `plugins/seedcrust/src/{lib,main}.rs`, and `plugins/crust-watcher/src/{lib,main}.rs` all enforce `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]` as of `seedcrust@836ef62`, so subscriber initialization must return `Result` or handle errors without `.unwrap()` / `.expect()`.
4. **CLI vs. daemon `stdout`/`stderr` separation:** Standalone CLI invocations (such as `crustarc -V` writing version output to `stdout`) require subscriber output on `stderr`, splitting human-readable formatting (standalone CLI) from JSON formatting (supervised daemon mode) so `stdout` remains uncorrupted.
5. **Unread verbosity flag:** `ArchiverRunConfig::verbose` (`-v` / `-vv` in `crustarc`) is unread as of `seedcrust@836ef62`.
6. **Inconsistent `[logging]` config defaults:** As of `seedcrust@836ef62`, `plugins/seedcrust/defaults.toml` defines a `[logging]` section, whereas `plugins/crustarc/defaults.toml` and `plugins/crust-watcher/defaults.toml` omit `[logging]`.

---

## 5. Implementation & Verification (`fix/test-bench-findings`, 2026-11-25)

### Issue `#29` — Subscriber Wiring & Structured Logging
- **Dependencies (`Cargo.toml`):** Added `tracing-subscriber = "0.3"` with `env-filter`, `json`, and `fmt` features.
- **Subscriber initialization (`logging.rs`):** Added `logging.rs` across `plugins/crustarc/src/logging.rs`, `plugins/seedcrust/src/logging.rs`, and `plugins/crust-watcher/src/logging.rs`:
  - Routes subscriber output to `stderr` so CLI flags such as `-V` and `-h` keep `stdout` clean.
  - Splits JSON formatting for supervised daemon mode from compact formatting for standalone CLI invocations.
  - Uses fallible `EnvFilter::try_new` + `.try_init()` to comply with `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]`.
- **Event levels:** Promoted `crustarc -p` packet logging to `info!`.
- **Test coverage:** Added 15 new unit/binary tests (including `plugins/crustarc/tests/observability_tests.rs`).
