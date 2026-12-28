# Provenance

AI tools were used to write this project. Upstream source was read during development, including SeisComP (AGPL-3.0), libslink, libmseed and slarchive. This is not a clean-room implementation. Licence notices are in [NOTICE](NOTICE).

Relationship is one of: **own work**, **adapted** (includes copied or translated), **interface facts only** (names, formats, layouts), **reference read** (the source was read while the code was written).

| Area | Source and version | Source licence | Relationship | Status |
| :--- | :--- | :--- | :--- | :--- |
| `plugins/crust-fdsnws/src/request.rs` | FDSN web service specifications | n/a | interface facts only | Rewritten from a specification by an implementer who did not see the earlier code, which followed SeisComP `fdsnws/request.py` |
| `plugins/crust-fdsnws/src/availability.rs` | FDSN availability specification 1.0 | n/a | interface facts only | Rewritten from a specification by an implementer who did not see the earlier code, which followed SeisComP `fdsnws/availability.py` |
| `plugins/crust-fdsnws/src/event/driver.rs`: event types | QuakeML 1.2 | n/a | interface facts only | The synonyms taken from SeisComP `fdsnws/event.py` were removed |
| `plugins/crust-fdsnws`: other files | FDSN web service specifications; SeisComP `fdsnws` behaviour | AGPL-3.0 (SeisComP) | reference read | Compared with SeisComP 7.5.0 on 2026-12-28: two error messages with identical or similar wording were replaced; the list of HTTP statuses in the event WADL is the same; storage, queries and XML handling differ |
| `plugins/crustarc/src/archive.rs`: path templates, record types and layouts | EarthScope slarchive 3.2 | Apache-2.0 | adapted (parts) | Attributed. Record buffering, overlap filter and idle check were rewritten from a specification by an implementer who did not see the earlier code, which had followed the slarchive copy in SeisComP `seedlink` (GPL-2.0-or-later) |
| `plugins/crustarc/src/cli.rs`: option names | slarchive | n/a | interface facts only | The help text was rewritten from the option parser; the earlier text was copied from the slarchive copy in SeisComP `seedlink` |
| `plugins/crust-watcher/src/latency.rs` | this project | Apache-2.0 | own work | The status names and limits taken from SeisComP `slmon2.py` were removed. The channel band order still matches it |
| `plugins/crust-watcher`: other files | SeisComP `slmon` and `slmon2` behaviour | AGPL-3.0 | reference read | Compared with SeisComP 7.5.0 on 2026-12-28: reads SeedLink INFO directly; no shared constants or wording found |
| `plugins/seedcrust`: server, Ringbuffer and Drivers | SeedLink specification; SeisComP `seedlink` 7.5.0; EarthScope ringserver | AGPL-3.0 (SeisComP), Apache-2.0 (ringserver) | reference read | No adaptation recorded |
| `plugins/seedcrust/src/drivers/legacy_pipe.rs` | SeisComP `seedlink` `plugin.h` packet layout | AGPL-3.0 | interface facts only | No adaptation recorded |
| `rust/e2e/tests/fdsnws_supervisor_e2e.rs`: event fixtures | this project | Apache-2.0 | own work | Invented events; earlier versions used SeisComP `fdsnws` test results |
| `rust/oracles` | compile libmseed, libslink (Apache-2.0) and SeisComP `seedlink` C code (AGPL-3.0, `plugin-oracle`) from outside the repository | as named | reference read | Local tests only; `plugin-oracle` must never be distributed |
| `scripts/licenses/musl-COPYRIGHT` | musl 1.2.6, copied from crustcomp | MIT | copied | Shipped in the licence texts of a musl build |
| Linked SDK crates | [seedcrust-sdk](https://github.com/kroniz-utab/seedcrust-sdk/blob/development/PROVENANCE.md), [crustcomp-sdk](https://github.com/kroniz-utab/crustcomp-sdk/blob/development/PROVENANCE.md) | see there | unmodified dependencies | See those records |
