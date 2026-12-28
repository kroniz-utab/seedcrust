# Releasing 0.1.0

**Not automated.** CI builds and tests; a maintainer runs these commands by hand. Release CrustComP first: packaging needs its `crustcomp plugin pack` with `--license`, `--notice` and `--third-party-licenses`.

You need Docker, Rust, `gh`, and `crustcomp` on `PATH` (or `CRUSTCOMP_BIN`). Start from a clean checkout.

## 1. Set the version

On a branch from `development`:

```bash
VERSION=0.1.0
sed -i "s/^version = \"$VERSION-dev\"/version = \"$VERSION\"/" Cargo.toml plugins/*/plugin.toml
cargo update --workspace        # Cargo.lock, workspace members only
./scripts/package-marketplace.sh   # rewrites the tracked marketplace.toml
git grep -n "$VERSION-dev"      # only old notes may remain
```

In `CHANGELOG.md`, rename `[Unreleased]` to `[0.1.0] - <date>` and add a new empty `[Unreleased]`. Say there that users of a `0.1.x` nightly need `crustcomp plugin upgrade <name>@seedcrust --allow-downgrade` once, and must run `crustcomp stop && crustcomp start` after it.

Open a pull request into `development`, merge it, then merge `development` into `stable` with a second pull request. Wait for CI on `stable`.

## 2. Package static (musl) binaries

Keep `VERSION` set for the commands below.

```bash
VERSION=0.1.0
git switch stable && git pull --ff-only
rm -rf release target/x86_64-unknown-linux-musl
docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo -v "$PWD":/src -w /src \
  rust:1-alpine sh -ec 'cargo build --release --locked --target x86_64-unknown-linux-musl \
      -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
    cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" target/x86_64-unknown-linux-musl/release/'
./scripts/package-marketplace.sh --skip-build --target x86_64-unknown-linux-musl \
  --rust-copyright target/x86_64-unknown-linux-musl/release/COPYRIGHT-library.html \
  --archive-base-url "https://github.com/kroniz-utab/seedcrust/releases/download/v$VERSION" \
  --output release/marketplace.toml --dist-dir release/dist
```

The script puts `LICENSE`, `NOTICE` and `THIRD-PARTY-LICENSES.txt` into each archive.

### Signing (optional)

Decide before the first release: a published key cannot be changed later (adding one later is possible). Create it once and keep it out of the repository:

```bash
openssl genpkey -algorithm ed25519 -out ~/seedcrust-release.pem
```

Then add `--sign-key ~/seedcrust-release.pem` to the packaging command.

## 3. Check

The packaging script has already checked digests, signatures and licence files. Also:

```bash
ls release/dist                                   # four archives, all named *-0.1.0.tar.zst
grep -n -E '^(version|archive|public_key)' release/marketplace.toml
for f in target/x86_64-unknown-linux-musl/release/{seedcrust,crustarc,crust-watcher,crust-fdsnws}; do
  "$f" --version; file "$f"                       # 0.1.0, statically linked
done
```

## 4. Tag and publish

An unpublished draft release and tag `v0.1.0` from an earlier attempt exist. Remove both first. If a repository ruleset protects `v*` tags, the owner has to lift it for this.

```bash
gh release delete "v$VERSION" --yes
git push origin ":refs/tags/v$VERSION" && git tag -d "v$VERSION"

git tag -a "v$VERSION" -m "SeedCrust $VERSION"
git push origin "v$VERSION"
gh release create "v$VERSION" --verify-tag --latest --title "SeedCrust $VERSION" \
  --notes-file <(sed -n "/^## \[$VERSION\]/,/^## \[/{/^## \[/!p}" CHANGELOG.md) \
  release/marketplace.toml release/dist/*.tar.zst
```

## 5. Verify from the release URL

In a throwaway root:

```bash
export CRUSTCOMP_ROOT="$(mktemp -d)/root"
crustcomp init
crustcomp marketplace add seedcrust "https://github.com/kroniz-utab/seedcrust/releases/download/v$VERSION"
crustcomp plugin install --bundle full@seedcrust
crustcomp plugin list
```

Then remove "There is no published release yet" from `README.md` in a pull request.
