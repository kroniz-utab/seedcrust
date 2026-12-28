# SeedCrust Engineering & Coding Standards

All code, tests, documentation, and commit artifacts across `kroniz-utab/seedcrust` must adhere to these standards.

## 1. Domain Vocabulary & Architecture Boundaries

- Use canonical terms from [GLOSSARY.md](./GLOSSARY.md) (`Plugin`, `Driver`, `Supervisor`, `Inventory`, `Scope`, `SourceId`, `NsTime`, `Sequence`, `RecordStream`, `AvailabilityIndexDriver`, `EventDriver`, `StationCache`, `Hot-Cold Stitching`, `EIDA Auth Bridge`, `WADL`). Avoid forbidden synonyms.
- Respect accepted ADRs under [docs/adr/](./docs/adr/) and [rust/DECISIONS.md](./rust/DECISIONS.md).
- Keep `/home/utabdev/seis-project/seiscomp` and `reference/` strictly read-only.
- Follow the provenance rule in [CONTRIBUTING.md](./CONTRIBUTING.md): do not copy or translate SeisComP source.
- Write all code, comments, docstrings, docs, and issue descriptions in English. Do not use emoticons or emoji anywhere.

## 2. Rust Safety, Error Handling & Lints

- Workspace enforces Rust edition `2024`, `clippy::unwrap_used = "deny"`, `clippy::expect_used = "deny"`, and `unsafe_code = "deny"` (with `clippy.toml` allowing `.unwrap()`/`.expect()` inside `#[cfg(test)]` test code only).
- `plugins/crust-fdsnws` MUST declare `#![forbid(unsafe_code)]` and `[lints] workspace = true`. The shared library crates come from crates.io; fix them in `crustcomp-sdk` or `seedcrust-sdk` first (ADR-0006).
- Never use `.unwrap()`, `.expect()`, or `panic!()` in non-test production paths; define domain error enums with `thiserror` and propagate `Result`.
- Keep functions small, cohesive, and shallowly nested; avoid duplicating logic across handlers or drivers.

## 3. Runtime & Dependency Rules

- **TLS crypto provider**: Standardize on `ring` (`default-features = false, features = ["ring", ...]`). Any binary using `rustls` or `sqlx` TLS must install the provider once at startup via `let _ = rustls::crypto::ring::default_provider().install_default();` to avoid dual-provider panics when transitive crates pull `aws-lc-rs`.
- **SQL (`sqlx`)**: Because `crust-fdsnws` supports SQLite, PostgreSQL, and MySQL/MariaDB via runtime `[*.database_url]`, NEVER use compile-time `sqlx::query!` / `sqlx::query_as!` macros. Use runtime `sqlx::query` / `sqlx::query_as` with backend-safe explicit binding (`i64::MAX` / omitted `LIMIT` when `offset` is supplied without `limit`, never `u64::MAX`). Always complete read transactions before streaming HTTP response bodies.
- **Filesystem watching (`notify`)**: Watch parent directories rather than individual file paths (to survive atomic temp-file + `rename()` replacements), and bridge sync `notify` callbacks into Tokio via bounded channels (`try_send`) with debouncing. Never block inside `notify` callbacks or perform synchronous I/O directly on async executor threads without `spawn_blocking` when heavy.
- **Auth & Scope**: Always intersect `AuthIdentity` permissions with CrustComP `ScopeFilter` before exposing station metadata, availability, or waveforms. Never leak `Content-Type` or `Content-Disposition` on `204 No Content` or `304 Not Modified` responses.

## 4. Verification Gate

Every crate change and wave merge must pass cleanly before commit:

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
