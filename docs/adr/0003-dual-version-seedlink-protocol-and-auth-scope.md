---
status: accepted
---

# Dual-Version SeedLink Protocol Surface (`crust-slink-proto`), Auth, and Scope Enforcement

We build an owned, `#![forbid(unsafe_code)]`, pure-Rust `crust-slink-proto` crate implementing full legacy SeedLink v3.1 alongside FDSN SeedLink v4.0, rejecting `seedlink-rs-protocol` (`0.4.0`) due to wire-parity and panic defects found in Ticket #2.

## Considered Options

- **Depend on `seedlink-rs-protocol` (`0.4.0`)**: Rejected because it omits `SLINFO`, emits `"END\r\n"` instead of 3-byte `"END"`, misparses 6-digit v4 decimal sequences as hex, fails on `DATA ALL` / `STATION *` / empty `SELECT` / v4 `INFO` filters, and contains `.unwrap()` panics.
- **SeedLink v4.0 only**: Rejected because legacy seismic clients (`slinktool`, `slarchive`, SeisComP 6, ObsPy v3) require strict SeedLink v3.1 backward compatibility.
- **Owned dual-version `crust-slink-proto` (Chosen)**: Guarantees exact v3.1 and v4.0 wire compliance verified differentially against EarthScope `libslink 4.4.0` (`tests/test_spec_v3.py`, `test_spec_v4.py`, `test_tls.py`) and `SeisComP/seedlink`.

## Decision Details

- **SeedLink v3.1 legacy parity**: Single-station mode (direct `DATA`/`FETCH`/`TIME` without `STATION` or `OK\r\n`), multi-station `STATION <sta> [<net>]`, `SELECT` (including empty reset and `!negation`), `BATCH`, `CAT` (3-byte `"END"`), 24-bit wrapping hex sequences, 520-byte `"SL"` frames, `SLINFO  `/`SLINFO *` (continuation flag at byte 7) XML replies, and 3-byte `"END"` on `FETCH` completion.
- **FDSN SeedLink v4.0 parity**: `HELLO` capability tokens (`SLPROTO:4.0`), `SLPROTO 4.0`/`3.1`, `USERAGENT`, `AUTH USERPASS|JWT`, wildcard `STATION <pattern>` with prior-match exclusion, multi-pattern `SELECT` (`:<filter>`), `DATA [seq|ALL [start [end]]]` (64-bit decimal seq, ISO-8601 UTC), `ENDFETCH` (3-byte `"END"`), 17-byte `"SE"` little-endian framing, and single-packet JSON `INFO` (`J`/`I`, `J`/`E`) with filters.
- **Cross-version bridging**: Serve miniSEED v2 to v3 clients (repacking miniSEED v3 to 512-byte v2 via `crust-mseed::repack_to_v2` when possible and cleanly skipping non-v2-representable records); serve native v2 or v3 to v4 clients.
- **Transport & Auth**: Plaintext TCP on port `18000` (v3.1 + v4.0) by default; opt-in `rustls` TLS listener on port `18500` when PEM cert/key are configured; opt-in v4 `AUTH USERPASS` (hashed credentials) and `AUTH JWT` (HS256/EdDSA/RS256), with public unauthenticated read open by default unless `require_auth = true` or stream restrictions are configured.
- **CrustComP `Scope` & `Assignment` enforcement**: `CAT`, `INFO`, and `STATION` strictly expose `runtime.visible_stations()` so hidden/unassigned stations never leak; live `SetScope` or `UnassignStations` revocations immediately halt packet delivery for revoked stations (closing single-station sessions whose sole station was revoked).

## Consequences

- `seedcrust`, `crustarc`, and `crust-watcher` share one verified SeedLink v3.1/v4.0 codec and client/server state machine.
- Operators can mix legacy SeedLink v3 clients and modern FDSN v4 TLS clients against the same `seedcrust` server.
