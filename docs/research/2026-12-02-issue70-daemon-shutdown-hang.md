# Issue #70 Research: `crustarc` Daemon Shutdown Hang & Sibling Audit (`2026-12-02`)

Primary-source investigation of [`kroniz-utab/seedcrust#70`](https://github.com/kroniz-utab/seedcrust/issues/70) against:
- `seedcrust` on disk at commit `1858043` (`development` / `origin/development`)
- `../crustcomp` on disk at commit `500fdc9` (`development` / `origin/development`)
- `kroniz-utab/crustcomp#31` and merged PR `kroniz-utab/crustcomp#32` (`a0f19b7`, 2026-12-02T07:35:26Z)

---

## Executive Summary

1. **Root cause confirmed in `plugins/crustarc/src/daemon.rs:93-117`:** `run_daemon()` moves `PluginRuntime` into the `"crustarc-control"` OS thread, blocks the main thread in `tokio_rt.block_on(run_archiver(...))`, and then unconditionally calls `control_handle.join()`. When `run_archiver()` exits independently (`Err(...)` or `Ok(...)`) without a prior `SIGTERM`/`SIGINT` or `ControlRequest::Shutdown`, nothing signals `PluginRuntime` to stop. `"crustarc-control"` continues running `step_once()`, keeping `var/run/crustarc.sock` open and answering `ControlRequest::Health` with `ok: true, status: "healthy"`, so `crustcompd` reports `state=running healthy=true` while archiving has permanently stopped.
2. **SDK prerequisite already landed and present on disk:** `kroniz-utab/crustcomp#31` was implemented in PR `#32` (`9725c03`, `577d843`, merged as `a0f19b7`) and is present in `../crustcomp/crates/crust-plugin-sdk/src/lib.rs` (repo at `500fdc9`). `seedcrust/Cargo.toml:27` uses `crust-plugin-sdk = { path = "../crustcomp/crates/crust-plugin-sdk" }`, so `PluginRuntime::shutdown_handle() -> PluginShutdownHandle` is immediately available without any upstream release bump.
3. **Sibling daemon audit (`marketplace.toml`):** None of the three sibling plugins (`seedcrust`, `crust-watcher`, `crust-fdsnws`) share `crustarc`'s `worker-exits-before-control_handle.join()` hang:
   - `crust-watcher` and `crust-fdsnws` spawn background Tokio tasks and immediately block on `sdk_thread.join()`, sending `shutdown_tx` only after `PluginRuntime::run()` exits.
   - `seedcrust` blocks the main thread on `ev_rx.recv()`, which only exits on `ControlEvent::Shutdown` (`on_shutdown()`) or sender drop when `"seedcrust-control"` exits.
   - Secondary (non-hanging) gaps exist in siblings: `seedcrust` swallows `runtime.run()` errors in `main.rs:163-169,187`; `crust-watcher` and `crust-fdsnws` log and drop individual HTTP/TLS listener tasks on accept/serve `Err` without shutting down `PluginRuntime`.
4. **Test seam gap:** `plugins/crustarc/tests/` tests `run_archiver()` error exits without `PluginRuntime` (`issue27_durability_tests.rs:525-620`) and tests `--daemon` happy-path `ControlRequest::Shutdown` (`observability_tests.rs:276-494`), but has no test covering early `run_archiver()` `Err`/`Ok` exit under `run_daemon()` / `--daemon`.

---

## 1. `crustarc` Daemon Mode Control Flow & Root Cause

### 1.1 Entry Point & Threading Topology

- CLI entry: `plugins/crustarc/src/main.rs:29-32` dispatches `CliMode::Daemon { root, set_overrides }` (triggered by bare `crustarc`, `--daemon`, `--root`, or `--set` per `plugins/crustarc/src/cli.rs:42-56`) to `crustarc::daemon::run_daemon()`.
- In `plugins/crustarc/src/daemon.rs`:
  - `CrustArcHooks` (`L14-L56`) owns `tx: mpsc::UnboundedSender<DaemonControlEvent>` and `shutdown: Arc<Notify>`.
    - `on_reload`, `on_assign_stations`, `on_unassign_stations`, `on_scope_filter` (`L20-L50`) push `DaemonControlEvent` into `tx`, mapping send failure to `Err("archiver loop stopped".to_string())`.
    - `on_shutdown` (`L52-L55`) sends `DaemonControlEvent::Shutdown` and calls `self.shutdown.notify_waiters()`.
  - `run_daemon()` (`L61-L118`):
    1. Resolves config and initializes tracing (`L65-L84`).
    2. Creates `(tx, rx) = mpsc::unbounded_channel()` and `shutdown = Arc::new(Notify::new())` (`L86-L87`).
    3. Builds `PluginRuntime::with_hooks(ctx, Box::new(hooks))?` (`L93`) and binds `var/run/crustarc.sock` eagerly via `runtime.bind()?` (`L94`).
    4. Spawns OS thread `"crustarc-control"` (`L97-L104`), moving `runtime` and `tx` into the closure:
       ```rust
       let res = runtime.run().map_err(CrustArcError::from);
       let _ = tx.send(DaemonControlEvent::Shutdown);
       rt_shutdown.notify_waiters();
       res
       ```
    5. Builds a multi-thread Tokio runtime (`L107-L109`) and blocks the main thread in:
       ```rust
       let archiver_res = tokio_rt.block_on(run_archiver(initial_cfg, Some(rx), shutdown));
       ```
       (`L110`)
    6. Unconditionally joins `"crustarc-control"` before inspecting either result (`L112-L116`):
       ```rust
       let control_res = control_handle
           .join()
           .map_err(|_| CrustArcError::Config("control runtime thread panicked".into()))?;
       control_res?;
       archiver_res?;
       ```

### 1.2 Behavior Across All 4 Exit Paths

| Trigger | `"crustarc-control"` (`PluginRuntime::run`) | Main thread (`run_archiver` -> `control_handle.join`) | `crustarc.sock` & `crustcompd` outcome |
| --- | --- | --- | --- |
| **`ControlRequest::Shutdown`** | `dispatch()` calls `self.request_shutdown()` (`../crustcomp/crates/crust-plugin-sdk/src/lib.rs:876-879`). Next `step_once()` sees `should_stop() == true`, runs `cleanup()` (`L924-L934`: sets `cleaned_up`, stores `shutdown = true`, calls `hooks.on_shutdown()`, drops listener & unlinks `crustarc.sock`), returns `Ok(false)`. `run()` exits `Ok(())`; closure also sends `DaemonControlEvent::Shutdown` and `notify_waiters()`. | `run_archiver()` wakes via `shutdown.notified()` (`stream.rs:149-151`) or `DaemonControlEvent::Shutdown` (`L157-L160`), runs `archives.shutdown()` & `save_state()`, returns. `control_handle.join()` returns immediately. | `crustarc.sock` unlinked; process exits cleanly (or with `archiver_res` error if final flush failed). |
| **`SIGTERM` / `SIGINT`** | `install_signal_handlers()` (`sdk lib.rs:49-66`) sets `SIGNAL_SHUTDOWN` on `SIGTERM`/`SIGINT` (`L43-L47`). `step_once()` polls `should_stop()` (`L689-L691`), calls `cleanup()` -> `hooks.on_shutdown()` + unlinks `crustarc.sock`, returns `Ok(false)`. Note: `run_daemon()` does **not** install Tokio signal handlers (those live only in `run_standalone()` at `stream.rs:100-108`). | Same as above: `on_shutdown()` + post-`run()` closure wake `run_archiver()`, then `control_handle.join()` completes. | `crustarc.sock` unlinked; clean exit within grace timeout. |
| **`run_archiver()` exits with `Err(...)`** | **Unnotified.** `runtime` was moved into `"crustarc-control"` (`daemon.rs:99`); no `PluginShutdownHandle` exists in `run_daemon()`. `run()` loops `step_once()` + `sleep(25ms)` forever (`sdk lib.rs:658-667`). | `run_archiver()` returns `Err(...)` and drops `rx` + `shutdown`. `run_daemon()` **blocks forever in `control_handle.join()`** (`daemon.rs:112-113`), never reaching `archiver_res?` (`L116`). | `crustarc.sock` stays bound; `ControlRequest::Health` keeps returning `ok: true, status: "healthy"` (`sdk lib.rs:768`). Silent zombie. |
| **`run_archiver()` exits with `Ok(...)`** | **Unnotified.** Same as `Err(...)` above. | `run_archiver()` returns `Ok(summary)` and drops `rx` + `shutdown`. `run_daemon()` **blocks forever in `control_handle.join()`** (`daemon.rs:112-113`). | `crustarc.sock` stays bound returning `"healthy"`; process never exits. |

### 1.3 Why `run_archiver()` Can Exit Independently with `Err` or `Ok`

In `plugins/crustarc/src/stream.rs:111-430`, `run_archiver()` can terminate without `SIGTERM` or `ControlRequest::Shutdown` via:

1. **Startup `connect_with_state(&config).await?` (`stream.rs:129`):**
   - `StateFile::load(path)?` (`L434`) on corrupt/unreadable state file.
   - `RecordStream::connect(stream_cfg).await?` (`L456`) on invalid URI, TLS config error, `AuthFailed`, `InvalidConfig`, or `shm://` open failure (`crates/crust-recordstream/src/error.rs:5-46`).
2. **In-loop `DaemonControlEvent::Reload` (`stream.rs:200-246`):**
   - `flush_and_save_state(...)` (`L201-L208`), `archives.shutdown()` (`L223-L226`), or `connect_with_state(&config).await` (`L237-L243`) fails (e.g., `ENOSPC`/`EIO` on flush/checkpoint or fatal reconnect config error).
3. **In-loop `maintenance_tick.tick()` (`stream.rs:249-287`):**
   - `archives.close_idle_at(...)` (`L250-L253`) or `flush_and_save_state` / `flush_buffered_and_save_state` (`L264-L282`) fails on `write_all` / `sync_data()` / `save_state` (e.g., `ENOSPC` or `EIO`).
4. **In-loop `stream.next_record()` (`stream.rs:288-298`):**
   - **`Err(err)` (`L290-L294`):** In `crates/crust-recordstream/src/client.rs`, `next_shm_or_backfill_record()` (`L760-L855`) propagates `shm.reader.try_read()?`, `WaveformEnvelope::from_ipc_frame(&frame)?`, or `step_shm_backfill()` errors; `next_seedlink_record()` (`L1370-L1570`) returns `Err` on `AuthFailed`, `InvalidConfig` (`L1565-L1566`), or non-miniSEED/non-envelope decode errors (`L1517`).
   - **`Ok(None)` (`L295-L298`):** Clean stream EOF, e.g., SeedLink `dialup = true` receiving `"END"` (`client.rs:1470-1480`) or `idle_timeout` expiring (`client.rs:1410-1415, 1527-1532`). This causes `run_archiver()` to exit with `Ok(summary)` (provided shutdown flush succeeds) — triggering the exact same `control_handle.join()` hang!
5. **In-loop `archives.archive_record(...)` (`stream.rs:321-335`):**
   - Returns `Err` on `parse_header` (`archive.rs:1163`), `render_path_template` / `verify_path_containment` (`L1176`, `L923`), `evict_priority_batch_slice` (`L1184`), `open_rendered_file_with_recovery_slice` (`L1193`, including unrecoverable `EMFILE`/`ENFILE` or `ENOSPC`/`EACCES`), `write_all` on capacity flush or direct write (`L659`, `L674`, `L697`), or `sync_data()` (`L744`, `L838`).
   - Sets `save_state_on_exit = false` and `loop_err = Some(err)`, breaks, runs `archives.shutdown()` (`stream.rs:402` -> `archive.rs:1280-1286`), logs any secondary `shutdown_err` (`L416-L418`, e.g., `ENOSPC` during `flush_all(true)`), and returns `Err(err)` (`L422`).
6. **In-loop `state_interval` checkpointing (`stream.rs:338-393`):**
   - `flush_and_save_state` / `flush_buffered_and_save_state` / `archives.flush_buffers()` fails (e.g., `ENOSPC` on `write_all`, `sync_data()`, or `.tmp` write/fsync/rename in `StateFile::write_atomic` via `stream.save_state()` at `client.rs:506-531`).
7. **Post-loop shutdown flush (`stream.rs:402-426`):**
   - Even if the loop exited cleanly (`loop_err == None`), `archives.shutdown()?` (`L425`) or `stream.save_state(...)?` (`L426`) returns `Err` on `ENOSPC`/`EIO`.

### 1.4 Health Probe & Supervisor Impact

- In `../crustcomp/bins/crustcomp/src/cmd_supervisor.rs`:
  - `Supervisor::tick_plugins()` (`L1598-L1624`) checks `poll_child_exit()` (`L1399-L1424`, calling `child.try_wait()`) and every `HEALTH_POLL_INTERVAL = 250ms` (`L27`) calls `poll_plugin_health()` (`L1426-L1470`), which sends `ControlRequest::Health` over `var/run/crustarc.sock` and assigns `managed.healthy = resp.ok` (`L1454`).
  - Because `crustarc` remains blocked in `control_handle.join()` with `"crustarc-control"` alive, `try_wait()` returns `Ok(None)` and `ControlRequest::Health` returns `ControlResponse { ok: true, status: "healthy", ... }` (`sdk lib.rs:768, 883-902`). `crustcompd` therefore keeps `crustarc` marked `state="running"`, `healthy=true` indefinitely, never scheduling backoff restart (`schedule_backoff`, `cmd_supervisor.rs:1411`).
  - **Secondary observable symptom on the zombie:** Since `run_archiver()` dropped `rx` on return, any subsequent `Reload`, `AssignStations`, `UnassignStations`, or `SetScope` RPC sent to `crustarc.sock` triggers `CrustArcHooks`' `self.tx.send(...).map_err(|_| "archiver loop stopped")` (`daemon.rs:24,33,42,49`), returning `ok: false` (`reload_failed` / `assign_failed` / `unassign_failed` / `scope_failed`), while `Health` and `Status` still report `ok: true, status: "healthy"`.

---

## 2. Prerequisite `kroniz-utab/crustcomp#31` and PR `#32` Verification

### 2.1 Repo & Branch Status

- **GitHub:** Issue `kroniz-utab/crustcomp#31` is **CLOSED**; PR [`kroniz-utab/crustcomp#32`](https://github.com/kroniz-utab/crustcomp/pull/32) (`feat(sdk): add PluginShutdownHandle and error-exit cleanup to PluginRuntime (#31)`, commits `9725c03` and `577d843`) was **MERGED** into `development` at `2026-12-02T07:35:26Z` (merge commit `a0f19b7883b8b388c93f39b76ae53e4bb4a2e0ac`).
- **On disk:** `../crustcomp` is at `500fdc9` (`development` / `origin/development`), one merge commit past `a0f19b7`. `seedcrust/Cargo.toml:27` declares `crust-plugin-sdk = { path = "../crustcomp/crates/crust-plugin-sdk" }`, so `seedcrust` builds directly against the updated SDK.

### 2.2 Exact SDK Implementation (`../crustcomp/crates/crust-plugin-sdk/src/lib.rs`)

- **`PluginShutdownHandle`** (`L422-L440`):
  - `#[derive(Clone, Debug)] pub struct PluginShutdownHandle { shutdown: Arc<AtomicBool> }` (automatically `Send + Sync`).
  - `request_shutdown(&self)` (`L432-L434`): `self.shutdown.store(true, Ordering::Release)`.
  - `is_shutdown(&self) -> bool` (`L437-L439`): `self.shutdown.load(Ordering::Acquire)`.
- **`PluginRuntime` fields & accessors**:
  - `shutdown: Arc<AtomicBool>` (`L455`, initialized `Arc::new(AtomicBool::new(false))` at `L483`).
  - `shutdown_handle(&self) -> PluginShutdownHandle` (`L673-L677`): clones `self.shutdown`.
  - `request_shutdown(&self)` (`L680-L682`): `self.shutdown.store(true, Ordering::Release)`.
  - `should_stop(&self) -> bool` (`L689-L691`): `self.shutdown.load(Ordering::Acquire) || SIGNAL_SHUTDOWN.load(Ordering::Relaxed)`.
- **`PluginRuntime::step_once(&mut self)`** (`L597-L637`):
  - Checks `self.should_stop()` before `bind()`/`accept()` (`L598-L601`), before every `listener.accept()` (`L607-L610`), and after `WouldBlock` (`L632-L635`). Whenever `should_stop()` is `true`, calls `self.cleanup()` and returns `Ok(false)`.
  - Note: on `listener.accept()` non-`WouldBlock`/non-`Interrupted` `Err` (`L628`), `step_once()` itself returns `Err(PluginSdkError::Io(err))` without calling `cleanup()`, leaving `cleanup()` to `run()`'s `Err` arm or `Drop`.
- **`PluginRuntime::run(&mut self)`** (`L641-L670`):
  1. Pre-signal check (`L642-L646`): if `self.shutdown.load(Ordering::Acquire)`, calls `self.cleanup()`, logs `"plugin runtime stopped"`, returns `Ok(())`.
  2. `install_signal_handlers()?` (`L647`).
  3. Post-signal-install check (`L648-L652`): if `self.should_stop()`, calls `self.cleanup()`, logs `"plugin runtime stopped"`, returns `Ok(())`.
  4. `self.bind()` (`L653-L656`): on `Err(err)`, calls `self.cleanup()` and returns `Err(err)`.
  5. Loop (`L658-L667`): `Ok(true)` sleeps `25ms`; `Ok(false)` breaks and logs `"plugin runtime stopped"`; `Err(err)` calls `self.cleanup()` and returns `Err(err)`.
- **`PluginRuntime::cleanup(&mut self)`** (`L924-L934`) & **`Drop`** (`L946-L950`):
  - Single-shot via `if self.cleaned_up { return; } self.cleaned_up = true;` (`L925-L928`).
  - Sets `self.shutdown.store(true, Ordering::Release)` (`L929`) so `PluginShutdownHandle::is_shutdown()` observes shutdown across all exit paths (`SIGTERM`, `ControlRequest::Shutdown`, handle, `bind()`/`step_once()` error, and `Drop`).
  - Invokes `self.hooks.on_shutdown()` (`L930`).
  - Drops `self.listener` and unlinks `self.socket_path` (`L931-L933`).

### 2.3 Adoption Note for `crustarc`

- In `plugins/crustarc/src/daemon.rs`, obtaining `let shutdown_handle = runtime.shutdown_handle();` before moving `runtime` into `"crustarc-control"` (`L99`), and calling `shutdown_handle.request_shutdown()` immediately when `tokio_rt.block_on(...)` returns (ideally also inside an RAII drop guard in case `run_archiver()` unwinds/panics) before `control_handle.join()`:
  - Causes `"crustarc-control"`'s `step_once()` loop to observe `should_stop() == true` within at most ~`25ms` (`sdk lib.rs:660`), run `cleanup()` (unlinking `var/run/crustarc.sock` and dropping the listener), and exit `runtime.run()` with `Ok(())`.
  - Unblocks `control_handle.join()`, allowing `run_daemon()` to propagate `archiver_res?` (and `control_res?`) promptly.
  - Note error precedence when both fail: if `run_archiver()` returned `Err(arch_err)` and `"crustarc-control"` also returned `Err(ctrl_err)`, checking `archiver_res` vs `control_res` should avoid hiding a primary archiver failure (or log one and return the primary error). Also note `tokio_rt` shutdown: `tokio_rt` (`daemon.rs:107`) is local to `run_daemon()` and dropped after `run_daemon()` returns; `run_archiver` runs directly inside `block_on(...)` with no detached background tasks left running except `run_standalone`'s signal task (which isn't spawned in `run_daemon`).

---

## 3. Audit of All Sibling Daemon Entry Points

`marketplace.toml:5-56` and `rust/e2e/src/lib.rs:27` define four Plugins in this repository: `seedcrust`, `crustarc`, `crust-watcher`, and `crust-fdsnws`.

| Plugin | Entry Point | Control Thread vs Worker Topology | Issue #70 Hang? | Secondary Shutdown / Error-Propagation Observations |
| --- | --- | --- | --- | --- |
| **`crustarc`** | `plugins/crustarc/src/daemon.rs:61-118` | `"crustarc-control"` thread runs `runtime.run()`; **main thread** blocks in `tokio_rt.block_on(run_archiver(...))` then calls `control_handle.join()` | **YES (Affected)** | `run_archiver()` `Err` or `Ok` leaves `PluginRuntime` alive forever; `crustarc.sock` keeps answering `healthy`. |
| **`seedcrust`** | `plugins/seedcrust/src/main.rs:106-189` | `"seedcrust-control"` thread runs `runtime.run()`; **main thread** blocks in `rt.block_on(while let Some(ev) = ev_rx.recv().await ...)` then `let _ = runtime_thread.join()` | **No** | `ev_rx.recv()` only exits on `ControlEvent::Shutdown` (`on_shutdown`) or sender drop when `"seedcrust-control"` exits (`main.rs:174-185`). However: (1) `runtime_thread` catches `Err(err)` from `runtime.run()` at `L163-L169`, logs it, and returns `()`, and `L187` discards `runtime_thread.join()`, so `seedcrust` exits `Ok(())` (`ExitCode::SUCCESS`) even if `PluginRuntime::run()` errors or panics; (2) `SeedcrustService` tasks (`run_tcp_listener`, `run_tls_listener`, `DriverManager` at `lib.rs:108-146`) are never joined/monitored until `shutdown()` (`L224-L226`), though `run_tcp_listener`/`run_tls_listener` loop forever on accept errors (`server.rs:194-197`) and `DriverManager::start_from_config` awaits driver startup errors synchronously before spawning `"seedcrust-control"` (`main.rs:137-160`). |
| **`crust-watcher`** | `plugins/crust-watcher/src/runtime.rs:161-273` | Tokio tasks (`http_handle`, `sup_handle`, `persist_handle`) are **spawned** (`L219-L254`); `"crust-plugin-sdk"` thread runs `plugin_runtime.run()` (`L256-L258`); **main thread** blocks immediately on `sdk_thread.join()` (`L260-L262`), then sends `shutdown_tx.send(true)` (`L264`), awaits tasks (`L265-L269`), flushes state (`L270`), and propagates `sdk_res?` (`L271`). | **No** | Main thread waits on `sdk_thread` first, never on workers first. Converse observation: `TcpListener::bind` is synchronous before thread spawn (`L209`), so bind failure fails fast; however, if `axum::serve` inside `http_handle` (`L221-L232`) later exits with `Err`, it logs `"HTTP server error: {e}"` and exits that task while `sdk_thread` continues reporting `healthy=true` on `crust-watcher.sock`. |
| **`crust-fdsnws`** | `plugins/crust-fdsnws/src/runtime.rs:501-693` | Identical to `crust-watcher`: synchronous `TcpListener::bind` (`L636`, `L656`) and DB connects (`L558`, `L621`), background Tokio tasks (`jwks`, `availability_indexer`, `hot_cache_consumer`, `station_cache_watcher`, `quakeml_ingest_task`, `serve_http`, `serve_tls`) pushed to `handles` (`L546-L674`); `"crust-plugin-sdk"` thread runs `plugin_runtime.run()` (`L676-L678`); **main thread** blocks immediately on `sdk_thread.join()` (`L680-L682`), then signals `shutdown_tx.send(true)`, awaits `handles` (`L684-L689`), and propagates `sdk_res?` (`L691`). | **No** | Main thread waits on `sdk_thread` first, never on workers first. Same converse observation as `crust-watcher`: if `serve_http` (`L647-L649`), `serve_tls` (`L670-L672`), or an async indexer/ingest task exits with `Err` after startup, it logs an error and terminates that task while `"crust-plugin-sdk"` stays alive reporting `healthy=true`. |

**Summary of Audit:** `crustarc` is the **only** plugin whose worker runs as the blocking foreground future on the main thread while `"crustarc-control"` is waited on afterward (`control_handle.join()`). `crust-watcher` and `crust-fdsnws` invert that ownership cleanly (main thread joins `sdk_thread` first and drives worker shutdown afterward). `seedcrust` shares the `crustarc` thread-placement pattern (`PluginRuntime` on `"seedcrust-control"`, main thread in `rt.block_on`), but avoids the hang because its `block_on` loop is solely a control-event receiver (`ev_rx.recv()`) driven by `SeedcrustHooks` rather than a data-plane loop that exits on I/O errors.

---

## 4. Existing Test Seams for Daemon & Control Runtime Lifecycle

### 4.1 `plugins/crustarc/tests/`

- **`plugins/crustarc/tests/integration_tests.rs:491-657`** (`crustcomp_daemon_hooks_filter_stations_reload_and_shutdown`):
  - Manually constructs `PluginRuntime::with_hooks`, spawns a custom `while runtime.step_once().unwrap()` thread (`L587-L591`), and runs `run_archiver(initial_cfg, Some(rx), Arc::clone(&shutdown))` (`L593`).
  - Tests `SetScope`, `AssignStations`, `Reload`, and `Shutdown` over UDS, then joins `rt_thread` and `arch_task`. Does **not** call `run_daemon()` and does **not** test `run_archiver()` exiting before `ControlRequest::Shutdown`.
- **`plugins/crustarc/tests/observability_tests.rs:276-494`**:
  - `crustarc_daemon_overrun_gap_emits_warning_and_backfill_completion_on_stderr` (`L276-L425`) and `crustarc_daemon_invalid_logging_level_falls_back_to_info` (`L428-L494`) spawn the real `crustarc --daemon --root <dir>` subprocess (`env!("CARGO_BIN_EXE_crustarc")`), wait for `var/run/crustarc.sock`, and shut down via `send_control_request(&sock_path, "test", &ControlRequest::Shutdown)`.
  - Best existing subprocess pattern for verifying real `--daemon` exit code, stdout/stderr, and `crustarc.sock` cleanup.
- **`plugins/crustarc/tests/issue27_durability_tests.rs:525-620`** (`regression_stream_error_exit_flushes_buffers_and_saves_state`):
  - Tests `run_archiver(cfg, None, ...)` returning `Err` on a corrupt `TOPIC_WAVEFORM` frame (`L591-L602`) and verifies flush + state save, but does **not** involve `PluginRuntime` or `run_daemon()`.
- **`plugins/crustarc/tests/issue51_fd_exhaustion_tests.rs`** & **`issue72_cancel_safety_tests.rs`**:
  - Test `ArchiveSet` / `ArchiveDataStream` (with an isolated `UnixListener` in `child_utc_day_rollover_under_rlimit_nofile` at `issue51_fd_exhaustion_tests.rs:458-493`) and `run_archiver` cancellation safety (`issue72_cancel_safety_tests.rs:199-219`), not `run_daemon()`.

### 4.2 Workspace E2E & SDK Tests

- **`rust/e2e/tests/supervisor_e2e.rs`** & **`rust/e2e/tests/fdsnws_supervisor_e2e.rs`**:
  - Exercise `crustcompd` Supervisor (`start`, `wait_plugins_healthy`, `reload`, `set-scope`, `assign-stations`, `stop`) end-to-end, but do not induce a `crustarc` runtime failure to assert `crustcompd` detects exit / removes `healthy=true`.
- **`plugins/crust-watcher/tests/integration_tests.rs:608-670`** (`plugin_runtime_uds_hooks_bridge_scope_assign_reload_and_shutdown`):
  - Exercises `PluginRuntime::run()` on a background thread with `WatcherHooks` and `ControlRequest::Shutdown`.
- **`../crustcomp/crates/crust-plugin-sdk/tests/sdk_contracts.rs:969-1462`** (added in PR `#32`):
  - Provides 6 regression tests for `PluginShutdownHandle` and error-exit / `SIGTERM` cleanup:
    - `shutdown_handle_stops_background_run_and_cleans_up_socket` (`L970-L1026`)
    - `shutdown_handle_before_run_and_step_once_is_idempotent` (`L1029-L1097`)
    - `shutdown_handle_observes_runtime_request_shutdown_and_rpc_shutdown` (`L1100-L1159`)
    - `shutdown_handle_concurrent_clones_stop_run_cleanly` (`L1162-L1211`)
    - `shutdown_handle_marks_cleanup_on_run_bind_error` (`L1214-L1246`)
    - `sigterm_stops_background_run_updates_shutdown_handle_and_cleans_up_socket` (`L1310-L1462`, isolated subprocess)

### 4.3 Recommended Test Seams for Fixing Issue #70

1. **In-process `run_daemon` / helper seam (`plugins/crustarc/src/daemon.rs` + `plugins/crustarc/src/lib.rs:8`):**
   - `crustarc::daemon::run_daemon(root_override, set_overrides)` is `pub`, making it directly callable from `plugins/crustarc/tests/`.
   - **Important caveat:** `PluginRuntime::run()` mutates process-global `static SIGNAL_SHUTDOWN: AtomicBool` and installs process-wide `SIGTERM`/`SIGINT` handlers (`../crustcomp/crates/crust-plugin-sdk/src/lib.rs:43-66`). Running multiple `run_daemon()` calls concurrently inside the same test binary process would race on `SIGNAL_SHUTDOWN`; subprocess tests avoid this completely.
2. **Subprocess `--daemon` integration tests (like `observability_tests.rs:276-425`):**
   - Spawn `env!("CARGO_BIN_EXE_crustarc")` with `--daemon --root <temp_root>` for:
     - **Early `Err` exit during active runtime** (e.g., `source = "shm"` where a corrupt `TOPIC_WAVEFORM` frame triggers `run_archiver()` `Err` after `crustarc.sock` already answered `ControlRequest::Health` `healthy`, or an archive target pointing to an existing regular file / read-only dir causing `archive_record()` to fail with `Err` after socket bind). Assert prompt non-zero exit (`!status.success()`), `crustarc.sock` removed, and `send_control_request(..., &ControlRequest::Health)` fails.
     - **Early `Ok` exit** (e.g., `source = "slink"` with a mock SeedLink server returning `"END"` or dialup/idle exit, or equivalent `run_archiver()` `Ok(())` exit). Assert prompt `status.success()`, `crustarc.sock` removed, and health probe fails.
     - **Control-plane `ControlRequest::Shutdown` and `SIGTERM`** regression checks ensuring `PluginShutdownHandle` + `on_shutdown` remain clean and prompt.
