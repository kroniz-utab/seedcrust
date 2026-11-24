---
status: accepted
---

# Owned Pure-Rust `crust-mseed` and Canonical `SourceId`

We build an owned, clean-room, `#![forbid(unsafe_code)]`, Apache-2.0 `crust-mseed` crate by translating EarthScope `libmseed 3.1.11` algorithms into Rust and proving bit-for-bit parity against the local read-only `libmseed 3.1.11` C oracle via `$rust-anything`, rather than depending on `miniseed-rs` or linking C `libmseed` via FFI.

## Considered Options

- **Depend on `miniseed-rs` (`0.2.2`)**: Rejected after primary-source audit (Issue #2) found hardcoded big-endian miniSEED v2 parsing, missing header-only/zero-copy parsing, rejection of `DE_TEXT` (`0`), panic paths on malformed v2 slices and `0/0` sample rates, and missing B100/B1001 `usec`/B2000/`time_correction` support.
- **Link C `libmseed 3.1.11` via FFI**: Rejected to preserve 100% pure-Rust, memory-safe production binaries with zero C runtime dependency on Linux `x86_64`.
- **Owned pure-Rust translation of `libmseed 3.1.11` (Chosen)**: Uses `rust-anything` C-ABI bridging (`packdata.c`, `genutils.c`, `unpack.c`, `parseutils.c`, `crc32c.c`, `lookup.c`, plus thin oracle wrappers for `unpackdata.c` and `pack.c`) for ground-truth verification while keeping production code 100% Rust with `serde_json` replacing `yyjson.c`.

## Decision Details

- **Canonical `SourceId`**: Structured `(network, station, location, band, source, subsource)` aligned with SeisComP 6/7 and FDSN conventions (`FDSN:NN_SSSSS_LL_B_S_SS`, accepting `XFDSN:` on input, lossless mapping to/from legacy fixed-width `(NET[2], STA[5], LOC[2], CHA[3])` with empty location `""` <-> `"  "`, and typed error when v3-only extended identifiers cannot fit v2).
- **Backward-compatible miniSEED v2 & v3 codec**: Zero-copy `parse_header` supporting big-endian and little-endian v2 records (`256 B`–`1 MiB`) and v3 records (CRC-32C + `serde_json` extra headers); v2 blockettes B100, B1000, B1001 (`usec`/timing quality), B2000 (opaque pass-through), and `time_correction`; full `libmseed 3.1.11` decode set (`DE_TEXT`, `INT16`, `INT32`, `FLOAT32`, `FLOAT64`, `STEIM1`, `STEIM2`, plus legacy `GEOSCOPE`, `CDSN`, `SRO`, `DWWSSN`); modern encode set (`TEXT`, `INT16`, `INT32`, `FLOAT32`, `FLOAT64`, `STEIM1`, `STEIM2`); and `repack_to_v2` / `repack_to_v3`.
- **Time & Attribution**: Leap-second-aware signed nanosecond `NsTime` backed by an embedded standard IERS leap-second table with optional runtime override file (`LIBMSEED_LEAPSECOND_FILE` / config). Repository includes an Apache-2.0 `NOTICE` crediting EarthScope Data Services for translated `libmseed` algorithms.

## Consequences

- `seedcrust`, `crustarc`, and `crust-watcher` share one zero-copy header parser and canonical `SourceId` type with no cross-crate identity translation drift.
- `seedcrust` can bridge miniSEED v3 upstream feeds to legacy SeedLink v3.1 clients (and vice versa) via `repack_to_v2` / `repack_to_v3`.
- All codec behavior changes must pass differential `rust-anything` oracle verification against local `libmseed 3.1.11`.
