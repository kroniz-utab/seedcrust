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

Repository rulesets freeze `stable` (`phase0-freeze-stable`) and forbid creating, moving or deleting `v*` tags (`phase0-freeze-release-tags`). An unpublished draft release and tag `v0.1.0` from an earlier attempt also exist. The script below disables the two rulesets, removes the draft and its tag, and enables the rulesets again when it ends, also on failure. It needs admin rights on the repository.

If it stops with `kill -9` or a lost machine, enable both rulesets by hand in the repository settings.

### Signing (optional)

Decide before the first release: a published key cannot be changed later (adding one later is possible). Create it once, keep it out of the repository, and export its path before running the script:

```bash
openssl genpkey -algorithm ed25519 -out ~/seedcrust-release.pem
export SEEDCRUST_SIGNING_KEY=~/seedcrust-release.pem
```

## 3. Release

Save this as a file outside the checkout and run it with `bash` from the root of a clean checkout.

```bash
set -euo pipefail

REPO=kroniz-utab/seedcrust
VERSION=0.1.0
TAG="v$VERSION"
URL="https://github.com/$REPO/releases/download/$TAG"
OUT="$(mktemp -d)"
TARGET=x86_64-unknown-linux-musl
unset CARGO_TARGET_DIR   # the steps below use ./target

stable_sha() { gh api "repos/$REPO/commits/stable" -q .sha; }
set_ruleset() { # id, active | disabled
  [[ "$(gh api -X PUT "repos/$REPO/rulesets/$1" -f enforcement="$2" -q .enforcement)" == "$2" ]]
}
# "id draft" for every release of the tag, drafts included. Empty means none; any error stops.
releases_of_tag() {
  gh api "repos/$REPO/releases" --paginate -q ".[] | select(.tag_name == \"$TAG\") | \"\(.id) \(.draft)\""
}

# Delete and push only in the intended repository.
for origin in "$(git remote get-url origin)" "$(git remote get-url --push origin)"; do
  [[ "$origin" =~ ^(https://github\.com/|git@github\.com:|ssh://git@github\.com/)$REPO(\.git)?$ ]] ||
    { echo "origin is $origin, not $REPO" >&2; exit 1; }
done
# Each answer is stored first: a failed command inside [[ ]] would not stop the script.
status="$(git status --porcelain)"
[[ -z "$status" ]] || { echo "checkout is not clean" >&2; exit 1; }
# A published release must never be removed. No release is fine (a second run).
releases="$(releases_of_tag)"
if grep -q ' false$' <<<"$releases"; then
  echo "release $TAG is already published: stop" >&2
  exit 1
fi

# Both ids first, so that nothing is disabled that could not be restored.
NAMES=(phase0-freeze-stable phase0-freeze-release-tags)
IDS=()
for name in "${NAMES[@]}"; do
  id="$(gh api "repos/$REPO/rulesets" -q ".[] | select(.name == \"$name\") | .id")"
  [[ "$id" =~ ^[0-9]+$ ]] || { echo "no ruleset $name" >&2; exit 1; }
  IDS+=("$id")
done

restore_rulesets() {
  local code=$? i failed=0
  trap - EXIT
  trap '' INT TERM HUP
  for i in "${!IDS[@]}"; do
    if ! set_ruleset "${IDS[i]}" active; then
      echo "NOT RESTORED: ruleset ${NAMES[i]} (id ${IDS[i]}). Enable it in the settings of $REPO now." >&2
      failed=1
    fi
  done
  if [[ "$code" == 0 ]]; then code=$failed; fi
  exit "$code"
}
trap restore_rulesets EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
for id in "${IDS[@]}"; do
  set_ruleset "$id" disabled
done

# Bring development into stable.
ahead="$(gh api "repos/$REPO/compare/stable...development" -q .ahead_by)"
if [[ "$ahead" != 0 ]]; then
  gh pr create -R "$REPO" --base stable --head development --title "Release $VERSION" --body "Release $VERSION." || true # it may exist from an earlier run
  gh pr merge -R "$REPO" development --merge
fi
SHA="$(stable_sha)"

# CI on exactly this commit must be green.
run=""
for _ in {1..30}; do
  run="$(gh run list -R "$REPO" --commit "$SHA" --workflow ci.yml --branch stable --json databaseId -q '.[0].databaseId')"
  [[ -n "$run" ]] && break
  sleep 10
done
[[ -n "$run" ]] || { echo "no CI run for $SHA" >&2; exit 1; }
gh run watch "$run" -R "$REPO" --exit-status

git fetch origin stable
git switch --detach "$SHA"
grep -qx "version = \"$VERSION\"" Cargo.toml || { echo "Cargo.toml is not at $VERSION" >&2; exit 1; }

# Remove the old draft and tag. Each release is read again right before it is deleted.
releases="$(releases_of_tag)"
while read -r id _; do
  [[ -n "$id" ]] || continue
  [[ "$(gh api "repos/$REPO/releases/$id" -q .draft)" == true ]] ||
    { echo "release $id of $TAG is not a draft: stop" >&2; exit 1; }
  gh api -X DELETE "repos/$REPO/releases/$id"
done <<<"$releases"
remote_tag="$(git ls-remote origin "refs/tags/$TAG")"
if [[ -n "$remote_tag" ]]; then
  git push origin ":refs/tags/$TAG"
fi
git tag -d "$TAG" 2>/dev/null || true

# Static (musl) binaries, then the archives and the catalog.
rm -rf "target/$TARGET"
docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo -v "$PWD":/src -w /src \
  rust:1-alpine sh -ec 'cargo build --release --locked --target x86_64-unknown-linux-musl \
      -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
    cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" target/x86_64-unknown-linux-musl/release/'
./scripts/package-marketplace.sh --skip-build --target "$TARGET" \
  --rust-copyright "target/$TARGET/release/COPYRIGHT-library.html" \
  --archive-base-url "$URL" --output "$OUT/marketplace.toml" --dist-dir "$OUT/dist"
for bin in seedcrust crustarc crust-watcher crust-fdsnws; do
  "target/$TARGET/release/$bin" --version | grep -F "$VERSION"
  file "target/$TARGET/release/$bin" | grep -E "static(-pie)? ?(ally )?linked"
done

# Tag the green commit, and check that the tag and stable still agree.
git tag -a "$TAG" -m "SeedCrust $VERSION" "$SHA"
git push origin "$TAG"
tagged="$(git ls-remote origin "refs/tags/$TAG^{}" | cut -f1)"
[[ "$tagged" == "$SHA" && "$(stable_sha)" == "$SHA" ]] || { echo "tag $tagged, stable $(stable_sha), tested $SHA" >&2; exit 1; }

# A draft first.
sed -n "/^## \[$VERSION\]/,/^## \[/{/^## \[/!p}" CHANGELOG.md > "$OUT/notes.md"
[[ -s "$OUT/notes.md" ]] || { echo "no notes for $VERSION in CHANGELOG.md" >&2; exit 1; }
gh release create "$TAG" -R "$REPO" --verify-tag --draft --title "SeedCrust $VERSION" \
  --notes-file "$OUT/notes.md" "$OUT/marketplace.toml" "$OUT"/dist/*.tar.zst

# Check what GitHub actually holds.
gh release download "$TAG" -R "$REPO" -D "$OUT/check"
cmp "$OUT/marketplace.toml" "$OUT/check/marketplace.toml"
python3 -I - "$OUT/check" "$URL" <<'PY'
import hashlib, os, subprocess, sys, tomllib

folder, url = sys.argv[1:]
with open(os.path.join(folder, "marketplace.toml"), "rb") as f:
    plugins = tomllib.load(f)["plugins"]
names = [f"{p['name']}-{p['version']}.tar.zst" for p in plugins]
assert len(plugins) == 4 and sorted(os.listdir(folder)) == sorted(names + ["marketplace.toml"])
for plugin, name in zip(plugins, names):
    path = os.path.join(folder, name)
    assert plugin["archive"] == f"{url}/{name}", plugin["archive"]
    with open(path, "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == plugin["sha256"], name
    for text in ("LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"):
        out = subprocess.run(["tar", "--zstd", "-xOf", path, text], check=True, capture_output=True)
        assert out.stdout.strip(), f"{name}: empty {text}"
print("assets ok")
PY

gh release edit "$TAG" -R "$REPO" --draft=false --latest

# Install from the public URL, in a throwaway root.
export CRUSTCOMP_ROOT="$OUT/root"
crustcomp init
crustcomp marketplace add seedcrust "$URL"
crustcomp plugin install --bundle full@seedcrust
crustcomp plugin list
echo "released $TAG at $SHA; files in $OUT"
```

## 4. Afterwards

Check that both rulesets are `active` again:

```bash
gh api repos/kroniz-utab/seedcrust/rulesets -q '.[] | .name + " " + .enforcement'
```

Then remove "There is no published release yet" from `README.md` in a pull request. If the public install failed, the release is already public: fix the cause and publish a new version. Do not move the tag.
