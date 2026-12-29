# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.1.0] - 2026-12-29

First stable release. SeedCrust is a CrustComP Marketplace with four Plugins for Linux `x86_64`, released as static binaries:

- `seedcrust`: SeedLink v3.1 and v4.0 server with a persistent ringbuffer, `shm://` egress, and the `chain`, `mseedscan`, `mseedfifo` and `legacy_pipe` Drivers.
- `crustarc`: waveform archiver (SDS, BUD, DLOG and custom layouts) that replaces `slarchive`.
- `crust-watcher`: station latency monitor with a JSON API and opt-in Prometheus metrics.
- `crust-fdsnws`: FDSN `dataselect`, `station`, `event` and `availability` web services.

### Install

```bash
curl -fsSL https://raw.githubusercontent.com/kroniz-utab/crustcomp/stable/install.sh | bash
export PATH="$HOME/.local/bin:$PATH"
crustcomp plugin install --bundle full   # or --bundle acquisition, --bundle webservices
crustcomp enable seedcrust crustarc crust-watcher crust-fdsnws
crustcomp start
```

The Plugins come from the official catalog, which `crustcomp init` registers. Alternatively, add this repository's releases: `crustcomp marketplace add seedcrust https://github.com/kroniz-utab/seedcrust/releases/latest/download`. The catalog is not signed in this release.

### Coming from a 0.1.x nightly

A nightly has a higher or incomparable version number, so upgrade each installed Plugin once with `--allow-downgrade`, then restart:

```bash
# A node set up before CrustComP 0.1.0 does not have the official catalog yet.
crustcomp marketplace add official https://raw.githubusercontent.com/kroniz-utab/crustcomp-plugins/main
crustcomp plugin upgrade seedcrust@official --allow-downgrade   # repeat for each installed Plugin
crustcomp stop && crustcomp start
```

The segmented ring does not read an old `ring.bin` file: the new ring starts empty (see the `seedcrust` configuration reference). These also changed:

- SeedLink `AUTH` from another host now needs TLS. If remote clients log in, give `seedcrust` a certificate (`server.tls_enabled`, `tls_cert_path`, `tls_key_path`, port 18500) and point them at `slinks://`, or set `server.allow_plaintext_auth = true` to keep sending passwords and tokens in clear text. Loopback clients are not affected.
- `crustarc` does not start with `retention_days = 1`, globally or in an `[[archives]]` entry. Set `0` (keep everything) or at least `2` before the upgrade.
- `crustarc` ignores `purge_interval_secs`; delete it. Expired files are now purged once a day at 00:00 UTC, and on startup and reload, at a limited pace. Keep disk space for one extra day of data.
- `fdsnws-availability` `format=text` starts with the column names of the FDSN specification (`#Network Station Location Channel ...`), and a request that would build more than 1,000,000 rows gets `413`.
- `fdsnws-event` `eventtype` matches only the requested QuakeML 1.2 names; synonyms are no longer added.
- The second, twelve-step status scale is gone, with the JSON fields `slmon_tier` and `slmon_status`, the metric `crust_watcher_station_slmon_tier` and its values in the `status` filter. Use `status` (`ok` / `warn` / `critical` / `offline`).
- New default limits in seconds (warn / critical / offline): 300 / 3600 / 86400, and for `LH` 3600 / 21600 / 172800. To keep the previous behaviour, set:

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

### Known limitations

- After a `kill -9` of `seedcrust` or `crustarc`, the archive can hold duplicate records. None are lost.
- A `crust-watcher` target that reads the ring (`endpoint = "auto"` or `shm://`) reads it again on every reload. The default target polls SeedLink and is not affected.
- A `crustarc` added later, or one that lost its State File, reads the local ring from its oldest record and can write records that are already archived. `initial_overlap_secs = 0` avoids most of this.
- `fdsnws-availability` covers archived files only, not data that is still only in the ring.
- `crust-fdsnws` does not apply `tag:` Scope rules.
- MariaDB and databases other than SQLite, PostgreSQL and MySQL are not verified.
