# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Removed

- **Breaking (`crust-watcher`):** the second, twelve-step status scale. The JSON fields `slmon_tier` and `slmon_status`, the metric `crust_watcher_station_slmon_tier` and its values in the `status` filter are gone. Use `status` (`ok` / `warn` / `critical` / `offline`).

### Changed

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
