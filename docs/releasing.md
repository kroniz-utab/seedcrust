# Releasing 0.1.0

**Not automated.** CI builds and tests; a maintainer runs these commands by hand. Release CrustComP first: packaging needs its `crustcomp plugin pack` with `--license`, `--notice` and `--third-party-licenses`.

You need Docker, Rust, `gh`, and `crustcomp` on `PATH` (or `CRUSTCOMP_BIN`). Start from a clean checkout.

## 1. Set the version

On a branch from `development`:

```bash
VERSION=0.1.0
sed -i "s/^version = \"$VERSION-dev\"/version = \"$VERSION\"/" Cargo.toml plugins/*/plugin.toml
sed -i "s/version = \"$VERSION-dev\"/version = \"$VERSION\"/" docs/guides/plugins/crust-fdsnws.md
cargo update --workspace        # Cargo.lock, workspace members only
./scripts/package-marketplace.sh   # rewrites the tracked marketplace.toml
git grep -n "$VERSION-dev"      # only old notes may remain
```

In `CHANGELOG.md`, rename `[Unreleased]` to `[0.1.0] - <date>` and add a new empty `[Unreleased]`. Say there that users of a `0.1.x` nightly need `crustcomp plugin upgrade <name>@seedcrust --allow-downgrade` once, and must run `crustcomp stop && crustcomp start` after it.

Open a pull request into `development`, merge it and wait for CI. Do not touch `stable` yet.

## 2. Know what is locked

Repository rulesets freeze `stable` (`phase0-freeze-stable`) and forbid creating, moving or deleting `v*` tags (`phase0-freeze-release-tags`). An unpublished draft release and tag `v0.1.0` from an earlier attempt also exist. [`scripts/release.sh`](../scripts/release.sh) handles all of this. It needs admin rights on the repository.

It refuses to start unless `origin` is this repository, the checkout is clean and both rulesets are `active`. It disables a ruleset only for the step that needs it, and restores both when it ends, also on failure or Ctrl-C. If it prints `NOT RESTORED`, run the command it shows. After `kill -9` or a lost machine, check both rulesets by hand.

It deletes only the old `v0.1.0` draft and its tag. Any other leftover draft, or another tag of the same name, makes it stop and say how to look at it.

### Signing (optional)

Decide before the first release: a published key cannot be changed later (adding one later is possible). Create it once, keep it out of the repository, and export its path before publishing:

```bash
openssl genpkey -algorithm ed25519 -out ~/seedcrust-release.pem
export SEEDCRUST_SIGNING_KEY=~/seedcrust-release.pem
```

## 3. Release

From the root of a clean checkout of `development`:

```bash
git pull --ff-only
scripts/release.sh promote 0.1.0   # waits for CI, merges development into stable
scripts/release.sh publish 0.1.0   # waits for CI on stable, packages, tags, publishes, verifies
```

`publish` builds static (musl) binaries in Docker, tags the green `stable` commit, creates the release as a draft, checks the downloaded assets, publishes it, and installs from the public URL. It leaves the checkout detached at the released commit.

## 4. Afterwards

```bash
gh api repos/kroniz-utab/seedcrust/rulesets -q '.[] | .name + " " + .enforcement'   # all active
```

Then remove "There is no published release yet" from `README.md` in a pull request. If the public install failed, the release is already public: fix the cause and publish a new version. Do not move the tag.

The script is tested with stub `gh` and `git` (`python3 -I scripts/test_release.py`, run by CI). It has not run against GitHub yet.
