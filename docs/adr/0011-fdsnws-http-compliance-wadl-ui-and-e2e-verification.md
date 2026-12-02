---
status: accepted
---

# FDSNWS HTTP Compliance, ObsPy-Hardened WADL, Embedded Builder UI, and Two-Tier Verification

`crust-fdsnws` enforces the FDSN Web Service Specification Commonalities v1.2 HTTP contract, dynamically generates ObsPy-compatible WADL and OpenAPI 3.1 descriptors, serves an embedded zero-CDN query builder UI and opt-in Prometheus `/metrics`, and verifies parity using a two-tier `$rust-anything` differential oracle and HTTP client E2E matrix.

## Considered Options

- **Port SeisComP static `.wadl` templates verbatim with regex line filtering**: Rejected because SeisComP's static WADL templates omit required `<doc>` elements on most `<param>` tags, omit `<resource path="auth">` on `dataselect.wadl`, omit `xsd:string` types on `eventid`/`quality`, and drift from runtime configuration.
- **Require external Python/Twisted or CDN JavaScript assets at runtime**: Rejected because CrustComP Plugins are standalone static Rust binaries that must operate air-gapped without CDN or Python runtime dependencies.
- **Strict FDSN HTTP middleware, dynamically generated ObsPy-hardened WADL, zero-CDN UI, and two-tier verification (Chosen)**: Guarantees wire compatibility with ObsPy, `EIDA/fdsnws_scripts`, Pyrocko, and SeisComP `fdsnws://` out of the box.

## Decision Details

- **HTTP Compliance & `RequestOptions` Rules**:
  - Enforce 2000-byte raw URI cap (`414 Request URI Too Large`), configurable `max_post_body_bytes` (`2 MiB`) / `dataselect_max_post_lines` (`10_000`) (`413`), and concurrency backpressure (`503` + `Retry-After`).
  - Render the exact 5-section `text/plain; charset=utf-8` FDSN error body for all `4xx`/`5xx` errors using canonical URLs (`public_base_url` > trusted proxy headers > `Host`).
  - Handle `nodata=204|404`: `204 No Content` MUST emit an empty body with zero `Content-Type` or `Content-Disposition` headers.
  - Emit `ETag`/`Last-Modified` on metadata/static endpoints and apply `gzip`/`zstd` compression only when requested via `Accept-Encoding`.
  - Accept POST `text/plain` bodies with global `key=value` lines (disallowing GET-only epoch boundaries) and 5- or 6-token stream lines (`NET STA LOC CHA START [END]`, `--` empty location, `*`/`?` wildcards, `#` comments, HTTP `400` on malformed syntax/dates).
- **ObsPy-Hardened WADL & OpenAPI 3.1**:
  - Dynamically render `/fdsnws/<service>/1/application.wadl` (`http://wadl.dev.java.net/2009/02`) reflecting active TOML flags (`includerestricted` default, `<resource path="auth">` when EIDA bridge is enabled, `allow_miniseed3`, `geojson`).
  - Every `<param>` includes a non-empty `<doc>` element and valid `xsd:*` type (`xsd:string` for `eventid` and `quality`) to satisfy ObsPy `WADLParser` and Pyrocko.
  - Expose `/openapi.json` (OpenAPI 3.1) and `/fdsnws/<service>/1/version` (`SpecMajor.SpecMinor.Implementation`).
- **Embedded Builder UI & Metrics**:
  - Embed a zero-CDN HTML/CSS/JS query builder UI (`/` landing index, `/fdsnws/<service>/1/`, `/fdsnws/<service>/1/builder*`), `/healthz`, and opt-in Prometheus `/metrics` (`[metrics].prometheus_enabled = false` default).
- **Two-Tier `$rust-anything` & E2E Verification**:
  - **Tier 1**: Pure-logic Python-vs-Rust differential fixtures against `SeisComP/main@44d0fb3` (branch `v7`) covering `request.py`, `availability.py`, `fastsds.py`, `Access`, and `http.py` edge cases.
  - **Tier 2**: Self-contained Rust integration/E2E suite porting `SeisComP/main@v7` `apps/fdsnws/test/` golden fixtures + hot-cold `seedcrust`/`crustarc` stitching tests in `rust/e2e`, supplemented by `scripts/run-fdsnws-e2e.sh` for live `ObsPy`/`fdsnws_fetch` parity when a `.venv` is provisioned.

## Consequences

- `cargo test --workspace` executes deterministic HTTP, WADL, XML/JSON/GeoCSV/miniSEED, and `seedcrust` stitching tests completely offline.
- ObsPy `Client(base_url)` + `set_eida_token()`, `fdsnws_fetch`, and SeisComP `fdsnws://` clients operate against `crust-fdsnws` without WADL or header-leak workarounds.
