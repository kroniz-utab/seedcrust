# Provenance

AI tools were used to write this project. Upstream source was read during development, including SeisComP (AGPL-3.0), libslink, libmseed and slarchive. This is not a clean-room implementation. Licence notices are in [NOTICE](NOTICE).

Relationship is one of: **own work**, **adapted** (includes copied or translated), **interface facts only** (names, formats, layouts), **reference read** (the source was read while the code was written).

| Area | Source and version | Source licence | Relationship | Status |
| :--- | :--- | :--- | :--- | :--- |
| `plugins/crust-fdsnws/src/request.rs` | SeisComP `main` 7.5.0 `fdsnws/request.py`; FDSN web service specifications | AGPL-3.0 | adapted | Independent rewrite planned before the first release |
| `plugins/crust-fdsnws/src/availability.rs` | SeisComP `main` 7.5.0 `fdsnws/availability.py`; FDSN availability specification | AGPL-3.0 | adapted | Independent rewrite planned before the first release |
| `plugins/crust-fdsnws/src/event/driver.rs`: event type mapping | SeisComP `main` 7.5.0 `fdsnws/event.py` | AGPL-3.0 | adapted | Independent rewrite planned before the first release |
| `plugins/crust-fdsnws`: other files | FDSN web service specifications; SeisComP `fdsnws` behaviour | AGPL-3.0 (SeisComP) | reference read | Not verified line by line |
| `plugins/crustarc/src/archive.rs` (parts) | EarthScope slarchive 3.2 and the SeisComP `seedlink` 7.5.0 copy of slarchive | Apache-2.0 (EarthScope); GPL-2.0-or-later (SeisComP copy) | adapted (parts) | Independent rewrite planned before the first release |
| `plugins/crustarc/src/cli.rs`: help text | SeisComP `seedlink` 7.5.0 `slarchive.c` | GPL-2.0-or-later | adapted (copied text) | Independent rewrite planned before the first release |
| `plugins/crust-watcher/src/latency.rs` | SeisComP `extras` 7.5.0 `slmon2.py` | AGPL-3.0 | adapted (names and values) | Independent rewrite planned before the first release |
| `plugins/crust-watcher`: other files | SeisComP `slmon2` behaviour | AGPL-3.0 | reference read | Not verified line by line |
| `plugins/seedcrust`: server, Ringbuffer and Drivers | SeedLink specification; SeisComP `seedlink` 7.5.0; EarthScope ringserver | AGPL-3.0 (SeisComP), Apache-2.0 (ringserver) | reference read | No adaptation recorded |
| `plugins/seedcrust/src/drivers/legacy_pipe.rs` | SeisComP `seedlink` `plugin.h` packet layout | AGPL-3.0 | interface facts only | No adaptation recorded |
| `rust/e2e/tests/fdsnws_supervisor_e2e.rs`: event fixtures | SeisComP `main` 7.5.0 `fdsnws` test results | AGPL-3.0 | adapted (copied values) | To be replaced before the first release |
| `rust/oracles` | compile libmseed, libslink (Apache-2.0) and SeisComP `seedlink` C code (AGPL-3.0, `plugin-oracle`) from outside the repository | as named | reference read | Local tests only; `plugin-oracle` must never be distributed |
| Linked SDK crates | [seedcrust-sdk](https://github.com/kroniz-utab/seedcrust-sdk/blob/development/PROVENANCE.md), [crustcomp-sdk](https://github.com/kroniz-utab/crustcomp-sdk/blob/development/PROVENANCE.md) | see there | unmodified dependencies | See those records |
