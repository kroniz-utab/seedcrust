---
status: accepted
---

# `crust-fdsnws` Plugin Topology, TOML Configuration, Shared `crust-auth`, and Marketplace Bundles

`crust-fdsnws` is an independently installable CrustComP Plugin in `kroniz-utab/seedcrust` (`plugins/crust-fdsnws`, targeting `v0.1.2`) serving FDSN Web Services v1.x over independent `[http]` and `[tls]` listeners, backed by a shared `#![forbid(unsafe_code)]` `crates/crust-auth` workspace library and distributed in `webservices` and `full` Marketplace Bundles.

## Considered Options

- **Require `seedcrust` or `crustarc` in `crust-fdsnws` `plugin.toml` `dependencies`**: Rejected because CrustComP's installer enforces declared dependencies strictly. Processing-only or archive-only nodes must be able to install `crust-fdsnws` standalone (`dependencies = []`) and read local archives or connect to remote `seedcrust` instances via `slink://`/`slinks://`.
- **Duplicate `plugins/seedcrust/src/auth.rs` inside `plugins/crust-fdsnws`**: Rejected because both `seedcrust` and `crust-fdsnws` enforce the same `[auth]` user/JWT/station-scope rules, and duplicating cryptographic parsing/validation creates drift.
- **Extract shared `crates/crust-auth` and keep FDSN protocol modules internal to `plugins/crust-fdsnws` (Chosen)**: Preserves a single verified `#![forbid(unsafe_code)]` authentication crate while keeping FDSN HTTP query/WADL/XML serialization cohesive inside `plugins/crust-fdsnws` until a second consumer exists.

## Decision Details

- **Plugin Manifest & Workspace Alignment**:
  - `plugins/crust-fdsnws/plugin.toml` declares `name = "crust-fdsnws"`, `dependencies = []`, `provides = ["fdsnws"]`, `consumes = ["waveform-shm", "seedlink-server"]`, `crustcomp_api = "^0.1.0"`, `ipc_proto = "1.0"`, `os = "linux"`, `arch = "x86_64"`.
  - Shared workspace version in `Cargo.toml` targets `0.1.2` for the `v0.1.2` release.
  - `marketplace.toml` keeps `acquisition = ["seedcrust", "crustarc", "crust-watcher"]`, adds `webservices = ["crust-fdsnws"]`, and adds `full = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"]`.
- **Canonical TOML Configuration (`plugins/crust-fdsnws/defaults.toml`)**:
  - Uses top-level sections `[logging]`, `[http]`, `[tls]`, `[services]`, `[[archives]]` (default `layout = "sds"`, `path = "var/data/archive"`, matching `crustarc`'s structure), `[index]`, `[realtime]`, `[inventory]`, `[events]`, `[auth]`, `[limits]`, and `[metrics]` (`prometheus_enabled = false`).
  - `[http]` (`enabled = true`, `bind = "127.0.0.1:8080"`) and `[tls]` (`enabled = false`, `bind = "127.0.0.1:8443"`, `http2 = true`) run independently so operators can bind HTTP behind a reverse proxy, TLS-only, or both during migration.
  - Canonical external URL resolution follows strict precedence: non-empty `public_base_url` > trusted proxy headers (`X-Forwarded-Proto`, `X-Forwarded-Host` only when `trust_proxy_headers = true` and peer IP matches `trusted_proxies`) > listener scheme + `Host` header.
- **Shared `#![forbid(unsafe_code)]` `crates/crust-auth`**:
  - Extracts `AuthConfig`, `UserPassEntry`, `AuthIdentity`, `Authenticator`, and `hash_password_sha256` from `plugins/seedcrust`, exposing protocol-agnostic `verify_userpass` / `verify_jwt` APIs while leaving a thin `crust_slink_proto::AuthCredentials` adapter in `plugins/seedcrust`.
  - Extends user entries to accept precomputed RFC 7616 HTTP Digest `HA1` hashes (`MD5` via `md-5` and `SHA-256` via `ring`) alongside existing salted SHA-256 entries, plus async OIDC/JWKS discovery/refresh (`reqwest` with `rustls-tls`) and an opt-in stateless HMAC EIDA `POST /fdsnws/dataselect/1/auth` credential minter/verifier (`ring::hmac`).
  - Always intersects authenticated `AuthIdentity` permissions with CrustComP `ScopeFilter` (`crust_plugin_sdk::ScopeFilter`).

## Consequences

- `seedcrust` and `crust-fdsnws` share one tested cryptographic verifier without leaking `crust-slink-proto` types into `crust-auth`.
- Operators can install `crust-fdsnws` individually (`--bundle webservices@seedcrust`) or alongside acquisition (`--bundle full@seedcrust`).
- Internal HTTP/FDSN submodules remain inside `plugins/crust-fdsnws` and are easy to promote later if another HTTP plugin needs them.
