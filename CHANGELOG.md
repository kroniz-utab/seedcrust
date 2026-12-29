# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Removed

- **Breaking (`crust-watcher`):** the second, twelve-step status scale. The JSON fields `slmon_tier` and `slmon_status`, the metric `crust_watcher_station_slmon_tier` and its values in the `status` filter are gone. Use `status` (`ok` / `warn` / `critical` / `offline`).

### Changed

- Plugin archives carry `LICENSE`, `NOTICE` and `THIRD-PARTY-LICENSES.txt`. Packaging needs a `crustcomp` whose `plugin pack` has these options.
- `NOTICE` credits EarthScope libslink and slarchive for the parts adapted from them.
- Added `PROVENANCE.md`, `CONTRIBUTING.md`, `SECURITY.md` and a licence check in CI.
- Removed the clean-room claim from current documents.
- **Breaking (`crust-watcher`):** new default limits in seconds (warn / critical / offline): 300 / 3600 / 86400, and for `LH` 3600 / 21600 / 172800. To keep the previous behaviour, set:

  ```toml
  [thresholds.default]
  warn_secs = 60.0
  critical_secs = 21600.0
  offline_secs = 432000.0

  [thresholds.bands.LH]
  warn_secs = 1800.0
  critical_secs = 86400.0
  offline_secs = 604800.0
  ```
- `fdsnws-availability` `format=text` now starts with the column names of the FDSN specification (`#Network Station Location Channel ...`).
- `fdsnws-event` `eventtype` matches only the requested QuakeML 1.2 names; synonyms such as `induced earthquake` are no longer added.
- `crust-fdsnws` request parsing and the availability service, and in `crustarc` the record buffering and the `-h` text, are new implementations. Error messages and the help have new wording.
- `fdsnws-availability`: one selection no longer affects another; `extent` keeps rows that only touch the time window; rates are equalised per channel and quality; `mergegaps` is rounded to the nanosecond; repeated POST lines count once; over 1,000,000 rows is `413`.
- FDSN requests: aliases of list parameters combine, and a losing alias value must be valid; `quality` accepts spaces and either case; `t`/`z` in times; valid dates outside nanosecond time are clamped; large POST bodies no longer take quadratic time.
- An empty `catalog=` or `contributor=` filters for the empty value; `limit` and `offset` accept a leading `+`.

### Fixed

- `crustarc` and `crust-watcher` wait for the `seedcrust` of their own node when it is still starting: only with `source` / `endpoint = "auto"`, a loopback `seedlink_url`, and `seedcrust` installed and enabled in the same CrustComP root. On a first start they used to stay on SeedLink, and `crustarc` lost the records received before it connected. A reload or stop ends the wait; `crustcomp status` shows `degraded` meanwhile. Use an explicit `slink://` address for tunnels and other servers.
- A consumer without saved state reads the local ring from its oldest record. Adding `crustarc` later, or losing its State File, can therefore write records that are already in the archive. `initial_overlap_secs = 0` (`-Fi:0`) avoids most of this; see the `seedcrust` configuration reference.
- `crust-fdsnws`: a record appended while a file was being indexed no longer causes a second, full reindex of that file and a reload of the availability snapshot.
- `crustarc`: a write that fails part way (full disk) no longer leaves a torn or doubled record; the file is cut back to its previous length. If the cut fails too, it is tried again before the next append to that file, which is refused until it works; this protection lasts only as long as the process runs. The State File does not advance past a failed write.
- `crust-watcher --version` prints the version instead of starting the daemon.
- README: registering a source checkout now works, and an upgrade says to restart.
- `run-fdsnws-e2e.sh` no longer feeds the availability WADL to ObsPy, which cannot parse it.
- Added `docs/releasing.md` and `scripts/release.sh`.
