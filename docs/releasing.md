# Releasing

Merging a pull request into `stable` publishes. Release CrustComP first: CI installs the released `crustcomp` (the version in [`scripts/install-crustcomp.sh`](../scripts/install-crustcomp.sh)) to pack the Plugins, so the `package` job fails until that release exists.

A push to `development`, `nightly`, `stable` or `phase*/**`, and a pull request into one of them, runs `build`, `test`, `licenses` and `package`. `package` runs the end-to-end tests, builds the static binaries, packs the archives and the catalog, checks them, and installs and starts the four Plugins. Only a push to `stable` also runs `release` and then installs the published release.

## Steps

`x.y.z` is the version to release.

1. In a pull request to `development`:
   - set `x.y.z` in `Cargo.toml` (`[workspace.package]`) and in every `plugins/*/plugin.toml`, then run `cargo update --workspace`;
   - run `./scripts/package-marketplace.sh` to update the tracked `marketplace.toml`;
   - in `CHANGELOG.md`, add `## [x.y.z] - <date>` below `[Unreleased]` and write it for operators: it is the release message. CI fails without it.
2. Check that the tag is free: `git ls-remote origin refs/tags/vx.y.z` prints nothing.
3. Open a pull request from `development` to `stable` and wait for its checks. `nightly` has diverged from `development`, so promotion does not go through it.
4. Merge it with a **merge commit**.

The `release` job then runs `scripts/publish-release.sh`: it creates the tag `vx.y.z`, creates the release as a **draft**, downloads the assets (`marketplace.toml` and four `.tar.zst` archives), checks asset names, versions in the catalog, digests, licence files and that each archive holds its binary, and only then publishes. It never starts a downloaded binary; the `package` job checks that the binaries say the version and are static. After that a second job, without write access, adds the Marketplace from `releases/latest/download` in a temporary root, installs the Plugins, starts them and requires them healthy.

The catalog is not signed. A published public key cannot be changed later.

5. After the release, open a pull request in [crustcomp-plugins](https://github.com/kroniz-utab/crustcomp-plugins) that sets the new version, archive URL and sha256 of the four Plugins (copy the entries from the released `marketplace.toml`) and the bundles `acquisition`, `webservices` and `full`. Users get the release from the official catalog after that merge.

## After a failure

The job is red. A draft may be left: it is not public, but everyone with write access sees it. Nothing is deleted automatically. Look at it, then delete it by hand:

```bash
gh api repos/kroniz-utab/seedcrust/releases --jq '.[] | select(.draft)'
gh api -X DELETE repos/kroniz-utab/seedcrust/releases/<id>
```

For a passing fault, re-run the failed job. A fix in the code needs a new pull request to `development` and a new promotion. If the tag was already created, a maintainer has to decide about it first. If the release is already public and only the installation check failed, publish a new version; do not move the tag.

If the tag already exists on another commit, the job publishes nothing and leaves a warning: raise the version. A re-run for the same commit publishes nothing either, but checks the published assets and the installation again.

`scripts/publish-release.sh` is tested with stub `gh` and `git`: `python3 -I scripts/test_release.py`.
