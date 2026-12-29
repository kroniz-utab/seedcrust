# Contributing

This repository holds the SeedCrust Plugins: `seedcrust`, `crustarc`, `crust-watcher` and `crust-fdsnws`. The shared crates live in [`seedcrust-sdk`](https://github.com/kroniz-utab/seedcrust-sdk) and [`crustcomp-sdk`](https://github.com/kroniz-utab/crustcomp-sdk). Code standards are in [CODING_STANDARDS.md](CODING_STANDARDS.md).

The [CrustComP contributing guide](https://github.com/kroniz-utab/crustcomp/blob/development/CONTRIBUTING.md) and [Code of Conduct](https://github.com/kroniz-utab/crustcomp/blob/development/CODE_OF_CONDUCT.md) apply here. Report security problems privately: see [SECURITY.md](SECURITY.md).

Base your branch on `development`. CI runs:

```bash
python3 -I scripts/test_third_party_licenses.py
python3 -I scripts/test_release.py
cargo build --workspace --locked
cargo test --workspace --locked --exclude seedcrust-e2e
cargo test -p seedcrust-e2e --locked   # needs a `crustcomp` binary (CRUSTCOMP_BIN or PATH)
cargo deny check licenses
```

The `package` job also builds the static binaries, packs them and installs them; see [docs/releasing.md](docs/releasing.md).

Also run `cargo fmt --check` and `cargo clippy --workspace --all-targets -- -D warnings`.

## Provenance

Do not copy or translate SeisComP source. Adapting other third-party code needs prior approval, a compatible licence and its notices. List every source you or your AI tool consulted in the pull request, and update [PROVENANCE.md](PROVENANCE.md) when the origin of code changes.

The crates under `rust/oracles/` compile upstream C code from outside this repository for local tests. `plugin-oracle` links AGPL-3.0 code: never distribute it or its test binaries.

Contributions are licensed under [Apache-2.0](LICENSE).
