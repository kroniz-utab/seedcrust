#!/usr/bin/env bash
# Release SeedCrust. Run from the root of a clean checkout; see docs/releasing.md.
#   scripts/release.sh promote <version>   merge development into the frozen stable branch
#   scripts/release.sh publish <version>   tag, package and publish the commit on stable
set -euo pipefail

REPO=kroniz-utab/seedcrust
NAMES=(phase0-freeze-stable phase0-freeze-release-tags)
# The unpublished v0.1.0 of an earlier attempt: the only thing this script ever deletes.
OLD_DRAFT_ID=458851269
OLD_DRAFT_DATE=2026-11-26
OLD_TAG_OBJECT=7b19760092d4fc9cda834a646a50ff6e1b955b63
TARGET=x86_64-unknown-linux-musl

die() { echo "$*" >&2; exit 1; }

# A failed command inside [[ ]] does not stop a script, so every answer is stored first.

ruleset_state() { gh api "repos/$REPO/rulesets/$1" -q .enforcement; }
set_ruleset() { gh api -X PUT "repos/$REPO/rulesets/$1" -f enforcement="$2" -q .enforcement >/dev/null; }

# Both ids, and both rulesets active, before anything is changed.
find_rulesets() {
  local name line id state
  IDS=()
  for name in "${NAMES[@]}"; do
    line="$(gh api "repos/$REPO/rulesets" -q ".[] | select(.name == \"$name\") | \"\(.id) \(.enforcement)\"")"
    read -r id state <<<"$line" || true
    [[ "$id" =~ ^[0-9]+$ ]] || die "no ruleset $name"
    [[ "$state" == active ]] || die "ruleset $name is '$state', not active: find out why first"
    IDS+=("$id")
  done
}

# Tries both, whatever happens to the other one, and believes only what it reads back.
restore_rulesets() {
  local i state failed=0
  for i in "${!IDS[@]}"; do
    set_ruleset "${IDS[i]}" active || true
    state="$(ruleset_state "${IDS[i]}")" || state=unknown
    if [[ "$state" != active ]]; then
      echo "NOT RESTORED: ruleset ${NAMES[i]} (state: $state). Run:" >&2
      echo "  gh api -X PUT repos/$REPO/rulesets/${IDS[i]} -f enforcement=active" >&2
      failed=1
    fi
  done
  return "$failed"
}

on_exit() {
  local code=$?
  trap - EXIT
  trap '' INT TERM HUP
  restore_rulesets || { [[ "$code" != 0 ]] || code=1; }
  exit "$code"
}

disable_ruleset() { # index
  trap on_exit EXIT
  set_ruleset "${IDS[$1]}" disabled
}

check_origin() {
  local fetch push url
  fetch="$(git remote get-url --all origin)"
  push="$(git remote get-url --push --all origin)"
  for url in "$fetch" "$push"; do
    [[ "$url" =~ ^(https://github\.com/|git@github\.com:|ssh://git@github\.com/)$REPO(\.git)?$ ]] ||
      die "origin is '$url', not $REPO"
  done
}

# Sets SHA to the head of branch $1 and waits for a green CI run of exactly that commit.
require_green_ci() {
  local run=""
  SHA="$(gh api "repos/$REPO/commits/$1" -q .sha)"
  [[ -n "$SHA" ]] || die "cannot read $1"
  for _ in {1..30}; do
    run="$(gh run list -R "$REPO" --commit "$SHA" --branch "$1" --workflow ci.yml --json databaseId -q '.[0].databaseId // empty')"
    [[ -z "$run" ]] || break
    sleep "${CI_POLL_SECONDS:-10}"
  done
  [[ -n "$run" ]] || die "no CI run for $SHA on $1"
  gh run watch "$run" -R "$REPO" --exit-status
}

# "id draft created_at" of every release of the tag, drafts included.
releases_of_tag() {
  gh api "repos/$REPO/releases" --paginate -q ".[] | select(.tag_name == \"$TAG\") | \"\(.id) \(.draft) \(.created_at)\""
}

promote() {
  local ahead number
  require_green_ci development
  ahead="$(gh api "repos/$REPO/compare/stable...$SHA" -q .ahead_by)"
  [[ "$ahead" =~ ^[0-9]+$ ]] || die "cannot compare stable and development"
  [[ "$ahead" != 0 ]] || { echo "stable already has $SHA"; return 0; }
  number="$(gh pr list -R "$REPO" --base stable --head development --json number -q '.[0].number // empty')"
  if [[ -z "$number" ]]; then
    gh pr create -R "$REPO" --base stable --head development --title "Release $VERSION" --body "Release $VERSION."
  fi
  disable_ruleset 0
  gh pr merge -R "$REPO" development --merge --match-head-commit "$SHA"
  restore_rulesets
  echo "stable has development $SHA. Next: scripts/release.sh publish $VERSION"
}

publish() {
  local releases id draft created remote_tag tag=none peeled now out url bin new_id readback expected
  releases="$(releases_of_tag)"
  while read -r id draft created; do
    [[ -n "$id" ]] || continue
    [[ "$draft" == true ]] || die "release $TAG is already published: stop"
    [[ "$id" == "$OLD_DRAFT_ID" && "$created" == "$OLD_DRAFT_DATE"* ]] || die "a draft release of $TAG exists (id $id, $created).
Look:   gh api repos/$REPO/releases/$id
Delete: gh api -X DELETE repos/$REPO/releases/$id"
  done <<<"$releases"

  require_green_ci stable
  git fetch origin stable
  git switch --detach "$SHA"
  grep -qx "version = \"$VERSION\"" Cargo.toml || die "Cargo.toml on stable is not at $VERSION"

  remote_tag="$(git ls-remote origin "refs/tags/$TAG")"
  if [[ -n "$remote_tag" ]]; then
    if [[ "${remote_tag%%$'\t'*}" == "$OLD_TAG_OBJECT" ]]; then
      tag=old
    else
      peeled="$(git ls-remote origin "refs/tags/$TAG^{}")"
      [[ "${peeled%%$'\t'*}" == "$SHA" ]] || die "tag $TAG exists and is not $SHA: stop.
Look: git ls-remote origin refs/tags/$TAG"
      tag=ok
    fi
  fi

  # Build and check everything before anything on GitHub changes.
  out="$(mktemp -d)"
  url="https://github.com/$REPO/releases/download/$TAG"
  sed -n "/^## \[$VERSION\]/,/^## \[/{/^## \[/!p}" CHANGELOG.md >"$out/notes.md"
  [[ -s "$out/notes.md" ]] || die "no notes for $VERSION in CHANGELOG.md"
  unset CARGO_TARGET_DIR # package-marketplace.sh reads ./target
  rm -rf "target/$TARGET"
  docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo -v "$PWD":/src -w /src \
    rust:1-alpine sh -ec "cargo build --release --locked --target $TARGET \
        -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
      cp \"\$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html\" target/$TARGET/release/"
  ./scripts/package-marketplace.sh --skip-build --target "$TARGET" \
    --rust-copyright "target/$TARGET/release/COPYRIGHT-library.html" \
    --archive-base-url "$url" --output "$out/marketplace.toml" --dist-dir "$out/dist"
  for bin in seedcrust crustarc crust-watcher crust-fdsnws; do
    "target/$TARGET/release/$bin" --version | grep -F "$VERSION"
    file "target/$TARGET/release/$bin" | grep -E "static(-pie)? ?(ally )?linked"
  done

  now="$(gh api "repos/$REPO/commits/stable" -q .sha)"
  [[ "$now" == "$SHA" ]] || die "stable moved from $SHA to $now: start again"

  if [[ -n "$releases" ]]; then # only the old draft gets this far
    draft="$(gh api "repos/$REPO/releases/$OLD_DRAFT_ID" -q '"\(.draft) \(.created_at)"')"
    [[ "$draft" == "true $OLD_DRAFT_DATE"* ]] || die "release $OLD_DRAFT_ID is no longer the old draft: $draft"
    gh api -X DELETE "repos/$REPO/releases/$OLD_DRAFT_ID"
  fi
  if [[ "$tag" != ok ]]; then
    disable_ruleset 1
    if [[ "$tag" == old ]]; then
      remote_tag="$(git ls-remote origin "refs/tags/$TAG")"
      [[ "${remote_tag%%$'\t'*}" == "$OLD_TAG_OBJECT" ]] || die "tag $TAG changed: stop"
      git push origin ":refs/tags/$TAG"
    fi
    git tag -f -a "$TAG" -m "SeedCrust $VERSION" "$SHA"
    git push origin "refs/tags/$TAG"
    restore_rulesets
  fi
  peeled="$(git ls-remote origin "refs/tags/$TAG^{}")"
  [[ "${peeled%%$'\t'*}" == "$SHA" ]] || die "tag $TAG is '$peeled', not $SHA"

  # A draft first; it is published only after what GitHub holds has been checked.
  gh release create "$TAG" -R "$REPO" --verify-tag --draft --title "SeedCrust $VERSION" \
    --notes-file "$out/notes.md" "$out/marketplace.toml" "$out"/dist/*.tar.zst
  releases="$(releases_of_tag)"
  read -r new_id draft created <<<"$releases" || true
  [[ "$new_id" =~ ^[0-9]+$ && "$draft" == true && "$releases" != *$'\n'* ]] || die "expected one draft, got: $releases"
  gh release download "$TAG" -R "$REPO" -D "$out/check"
  cmp "$out/marketplace.toml" "$out/check/marketplace.toml"
  check_assets "$out/check" "$url" "$VERSION"

  gh api -X PATCH "repos/$REPO/releases/$new_id" -F draft=false -f make_latest=true -q .draft
  readback="$(gh api "repos/$REPO/releases/$new_id" -q '.draft, (.assets[].name)')"
  expected="$({
    echo false
    printf '%s\n' marketplace.toml {crust-fdsnws,crust-watcher,crustarc,seedcrust}"-$VERSION.tar.zst" | LC_ALL=C sort
  })"
  [[ "$({ head -n1 <<<"$readback"; tail -n +2 <<<"$readback" | LC_ALL=C sort; })" == "$expected" ]] ||
    die "published release $new_id is not as expected:
$readback"

  # Install from the public URL, in a throwaway root.
  export CRUSTCOMP_ROOT="$out/root"
  crustcomp init
  crustcomp marketplace add seedcrust "$url"
  crustcomp plugin install --bundle full@seedcrust
  crustcomp plugin list
  echo "released $TAG at $SHA; files in $out"
}

check_assets() { # folder, base URL, version
  python3 -I - "$1" "$2" "$3" <<'PY'
import hashlib, os, subprocess, sys, tomllib

folder, url, version = sys.argv[1:]
with open(os.path.join(folder, "marketplace.toml"), "rb") as f:
    plugins = tomllib.load(f)["plugins"]
found = sorted((p["name"], p["version"]) for p in plugins)
assert found == [(n, version) for n in ("crust-fdsnws", "crust-watcher", "crustarc", "seedcrust")], found
names = [f"{p['name']}-{p['version']}.tar.zst" for p in plugins]
assert sorted(os.listdir(folder)) == sorted(names + ["marketplace.toml"])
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
}

main() {
  local command="${1:-}" status
  VERSION="${2:-}"
  [[ "$command" =~ ^(promote|publish)$ && "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] ||
    die "usage: $0 promote|publish <version>"
  TAG="v$VERSION"
  trap 'exit 130' INT
  trap 'exit 143' TERM HUP
  check_origin
  status="$(git status --porcelain)"
  [[ -z "$status" ]] || die "checkout is not clean"
  find_rulesets
  "$command"
}

# One line, read in full before it runs: `publish` switches the checkout under this file.
main "$@"; exit
