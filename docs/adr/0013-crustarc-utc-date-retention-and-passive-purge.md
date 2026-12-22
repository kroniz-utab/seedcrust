---
status: accepted
---

# `crustarc` UTC-Date Archive Retention and Passive Cross-Plugin Purge

`crustarc` provides opt-in, TOML-configured archive retention (`retention_days = 0` unlimited by default) that prunes `SDS`, `BUD`, and `DLOG` files strictly by their parsed UTC `YYYY.DDD` filename date on a single non-overlapping background worker, relying on passive filesystem reconciliation in `crust-fdsnws` with zero cross-Plugin IPC or locking.

## Considered Options

- **Filesystem `mtime` pruning (SeisComP `v7` `purge_datafiles` cron style)**: Rejected as the primary age basis because touching, copying, rsyncing, or backfilling files resets `mtime`, decoupling retention from actual seismic recording dates and forcing operators to maintain external cron scripts outside CrustComP.
- **Active IPC / file locking between `crustarc` and `crust-fdsnws`**: Rejected because primary-source auditing of SeisComP `v7` (`slarchive`/`purge_datafiles`, `scardac`, `fdsnws`) and `plugins/crust-fdsnws` confirms that `fdsnws-dataselect` already degrades safely on `ENOENT` (`204`/`404`, never `500`), POSIX unlinked open FDs read cleanly to EOF, and `crust-fdsnws` reconciles deleted files passively via `notify` + 60s fallback sweeps.
- **In-process UTC `YYYY.DDD` non-blocking purge with passive `crust-fdsnws` reconciliation (Chosen)**: Keeps retention self-contained inside `crustarc`, immune to `mtime` drift, safe against active ingestion FDs, and zero-coupling across Plugins.
- **Sweep every `purge_interval_secs` (the original schedule, default 1 h)**: Rejected because a day only expires at 00:00 UTC, so every other sweep walks the whole archive for nothing new.
- **One sweep per UTC day at 00:00 UTC (Chosen)**: Follows the date the cutoff is computed from, and needs no timer or setting.

## Decision Details

- **TOML-only opt-in configuration (default unlimited)**:
  - Top-level `retention_days = 0` (`u64`, disabled/unlimited by default) in `plugins/crustarc/defaults.toml` (above `[logging]`).
  - Optional per-`[[archives]]` `retention_days: Option<u64>` (`None` inherits top-level; `Some(0)` disables retention for that target; `Some(N)` overrides to `N`).
  - The minimum is 2 days: `retention_days = 1`, top-level or per-`[[archives]]`, is a config error at startup and on reload (a rejected reload keeps the running config).
  - `purge_interval_secs` was removed. A TOML file that still has the key loads, and the key is ignored.
  - No standalone CLI purge flags/subcommands and no disk-quota watermarks; per-station `Station Binding` / `Binding Profile` (`[plugins.slarchive] keep`) overrides are deferred to a follow-up ticket via a `RetentionPolicy` seam (`default_days` + optional per-`NET_STA` override map).
- **Strict UTC calendar-day cutoff & `Archive Layout` grammar**:
  - Prune strictly when `file_date < today_utc - N` using exact leap-year Gregorian arithmetic on parsed `(YYYY, DDD)`, preserving `today_utc` plus `N` prior full UTC days and never pruning `today_utc` or future-dated files.
  - Only files strictly matching `SDS` (`NET.STA.LOC.CHA.T.YYYY.DDD`), `BUD` (`STA.NET.LOC.CHA.YYYY.DDD`), or `DLOG` (`STA.NET.CHA.T.YYYY.DDD.HHMM`) are eligible; unrecognized files are untouched, symlinks are never traversed (`symlink_metadata`), `ArchiveLayout::Custom` targets are skipped with a one-time `WARN`, and empty subdirectories are removed bottom-up strictly inside `archive_base_dir()`.
- **Non-blocking sweep, open-FD protection, and reload safety**:
  - Sweeps run on a single non-overlapping `tokio::task::spawn_blocking` worker triggered immediately on startup (and on `DaemonControlEvent::Reload` when retention is enabled), so a `crustarc` that was down, restarted or reloaded around midnight does not skip a day. After that the 500 ms maintenance tick starts one when the current UTC date differs from the date of the last started sweep. A sweep still running at midnight is followed by the next one when it ends.
  - Each sweep snapshots all open paths across `ArchiveSet` (`ArchiveDataStream::groups`) to skip active FDs and checks an `Arc<AtomicBool>` cancellation flag per entry so `Reload` or `Shutdown` aborts in-flight deletions promptly. Retention-only reloads update purge scheduling without closing open archive FDs.
  - The sweep is paced: after each removed file it waits 4x as long as that delete took (at most 10 s; waits under 1 ms are skipped), checking the cancellation flag every 100 ms. Deleting a whole expired day back to back kept a rotational disk at 99% for up to two hours; paced, the purge takes about 20% of the disk's time, more when a single delete takes over 2.5 s. On a fast filesystem it barely waits.

## Consequences

- Existing `crustarc` deployments experience zero behavioral change unless `retention_days > 0` is explicitly configured in TOML.
- Historical files backfilled with a `YYYY.DDD` date older than `today_utc - N` are preserved while open in `ArchiveSet`, then pruned on a subsequent sweep once closed — a deliberate deviation from SeisComP's `mtime`-based `purge_datafiles`.
- `crust-fdsnws` availability reflects purged files within ~200 ms–1 s under `notify` (on fallback, by the end of the first sweep that starts after the removal: at most one `sweep_interval_secs` plus that sweep's duration) without cross-Plugin coordination.
- Expired files are deleted once per day, starting at 00:00 UTC, so a late backfill of an already expired day stays until the next midnight, reload or restart.
- A clock that steps back to an earlier UTC date cancels the running sweep, whose cutoff may cover valid days, and starts one with the corrected date. Files already deleted under the wrong date are lost.
- A sweep can run for hours. Freed space comes back gradually and expired data stays queryable meanwhile, so size the disk for one extra day of data. One `INFO` line marks the first wait; the summary (`duration_ms` is wall time) follows at the end.
- The open-path snapshot and UTC day are those of the sweep's start. A day that expires meanwhile waits for the next sweep; an already expired file opened mid-sweep (late backfill) can be removed while still open.
