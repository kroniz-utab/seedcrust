#!/usr/bin/env bash
# The release job: tag $GITHUB_SHA, create a draft release from dist/, download the assets back,
# check them and only then publish. See docs/releasing.md.
# Env: TAG (vx.y.z), GITHUB_SHA, GH_TOKEN, GITHUB_OUTPUT. Writes published=true when TAG is
# published from GITHUB_SHA.
# `publish-release.sh check <dir>` only checks the assets in <dir> and runs the binaries (every CI
# run does this); it needs TAG alone. Publishing never starts a binary: it holds a write token.
set -euo pipefail
shopt -s inherit_errexit
: "${TAG:?}"

repo=kroniz-utab/seedcrust
tag=$TAG
version=${TAG#v}
url="https://github.com/$repo/releases/download/$tag"
plugins=(crust-fdsnws crust-watcher crustarc seedcrust)
assets=(marketplace.toml)
for plugin in "${plugins[@]}"; do
    assets+=("$plugin-$version.tar.zst")
done

die() {
    echo "publish-release: $*" >&2
    exit 1
}

# Exactly the five assets; versions, URLs, digests, licence files and a binary in each archive.
check_assets() { # folder
    python3 -I - "$1" "$url" "$version" <<'PY'
import hashlib, os, subprocess, sys, tomllib

folder, url, version = sys.argv[1:]
with open(os.path.join(folder, "marketplace.toml"), "rb") as f:
    plugins = tomllib.load(f)["plugins"]
found = sorted((p["name"], p["version"]) for p in plugins)
assert found == [(n, version) for n in ("crust-fdsnws", "crust-watcher", "crustarc", "seedcrust")], found
names = [f"{p['name']}-{p['version']}.tar.zst" for p in plugins]
assert sorted(os.listdir(folder)) == sorted(names + ["marketplace.toml"]), os.listdir(folder)
for plugin, name in zip(plugins, names):
    path = os.path.join(folder, name)
    assert plugin["archive"] == f"{url}/{name}", plugin["archive"]
    with open(path, "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == plugin["sha256"], name
    for text in ("LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"):
        out = subprocess.run(["tar", "--zstd", "-xOf", path, text], check=True, capture_output=True)
        assert out.stdout.strip(), f"{name}: empty {text}"
    members = subprocess.run(["tar", "--zstd", "-tf", path], check=True, capture_output=True, text=True)
    assert plugin["name"] in members.stdout.splitlines(), f"{name}: no binary"
PY
    echo "assets ok"
}

check_binaries() { # folder; they say the version and are static
    local plugin out
    out="$(mktemp -d)"
    for plugin in "${plugins[@]}"; do
        tar --zstd -xf "$1/$plugin-$version.tar.zst" -C "$out" "$plugin"
        # crustarc answers as slarchive does: "crustarc version: x.y.z".
        [[ "$("$out/$plugin" --version)" =~ ^$plugin(\ version:)?\ ${version//./\\.}$ ]] ||
            die "$plugin does not say version $version"
        file "$out/$plugin" | grep -qE 'static(-pie|ally)[ -]linked' || die "$plugin is not a static binary"
    done
    rm -rf "$out"
    echo "binaries ok"
}

# The assets as GitHub serves them, in $check.
download_assets() {
    check="$(mktemp -d)"
    trap 'rm -rf "$check"' EXIT
    gh release download "$tag" -R "$repo" --dir "$check"
}

assert_published() { # release id: not a draft, with exactly the expected asset names
    local back expected
    back="$(gh api "repos/$repo/releases/$1" --jq '.draft, .assets[].name')"
    expected="$(printf 'false\n' && printf '%s\n' "${assets[@]}" | LC_ALL=C sort)"
    back="$(head -n 1 <<<"$back" && tail -n +2 <<<"$back" | LC_ALL=C sort)"
    [ "$back" = "$expected" ] || die "release $1 reads back as: $back"
}

if [ "${1:-}" = check ]; then
    check_assets "${2:?usage: publish-release.sh check <dir>}"
    check_binaries "$2"
    exit 0
fi
: "${GITHUB_SHA:?}" "${GITHUB_OUTPUT:?}"

check_origin() {
    local fetch push u
    fetch="$(git remote get-url --all origin)"
    push="$(git remote get-url --push --all origin)"
    [ -n "$fetch" ] && [ -n "$push" ] || die "origin has no URL"
    for u in $fetch $push; do
        case "${u%.git}" in
            "https://github.com/$repo" | "git@github.com:$repo" | "ssh://git@github.com/$repo") ;;
            *) die "origin is $u, not $repo" ;;
        esac
    done
}

releases() { # "id<TAB>draft" for each release of the tag, drafts too
    local all
    all="$(gh api --paginate "repos/$repo/releases?per_page=100" --jq '.[] | [.id, .tag_name, .draft] | @tsv')"
    awk -F'\t' -v tag="$tag" '$2 == tag { print $1 "\t" $3 }' <<<"$all"
}

remote_tag() { # the commit of the tag on origin, empty when there is no tag
    local refs
    refs="$(git ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}")"
    awk '$2 ~ /\^\{\}$/ { peeled = $1; next } { plain = $1 } END { print peeled ? peeled : plain }' <<<"$refs"
}

check_origin
tagged="$(remote_tag)"
if [ -n "$tagged" ] && [ "$tagged" != "$GITHUB_SHA" ]; then
    echo "::warning::$tag already exists, nothing published. Raise the version to release."
    exit 0
fi
found="$(releases)"
case "$found" in
    "") ;;
    *true*) die "a draft for $tag exists; nothing was deleted. Look: gh api repos/$repo/releases --jq '.[] | select(.draft)'. Delete it by hand: gh api -X DELETE repos/$repo/releases/<id>, then re-run this job." ;;
    *)
        [ "$tagged" = "$GITHUB_SHA" ] || die "$tag has a release but no tag"
        # A re-run: check the public release again, or a failed check would turn green. It is checked
        # against its own catalog: a rebuild need not be bit-identical with what was published.
        download_assets
        check_assets "$check"
        assert_published "${found%%$'\t'*}"
        echo "published=true" >>"$GITHUB_OUTPUT"
        exit 0
        ;;
esac

scripts/release-notes.sh "$version" >notes.md
if [ -z "$tagged" ]; then
    gh api -X POST "repos/$repo/git/refs" -f ref="refs/tags/$tag" -f sha="$GITHUB_SHA" >/dev/null
fi
tagged="$(remote_tag)"
[ "$tagged" = "$GITHUB_SHA" ] || die "$tag on origin is '$tagged', not $GITHUB_SHA"

gh release create "$tag" -R "$repo" --draft --verify-tag --title "SeedCrust $version" --notes-file notes.md \
    "${assets[@]/#/dist/}"
line="$(releases)"
IFS=$'\t' read -r id draft <<<"$line"
[[ $id =~ ^[0-9]+$ && $draft = true && $line != *$'\n'* ]] || die "expected one draft for $tag"

download_assets
cmp dist/marketplace.toml "$check/marketplace.toml"
check_assets "$check"

gh api -X PATCH "repos/$repo/releases/$id" -F draft=false -f make_latest=true >/dev/null
assert_published "$id"
echo "published=true" >>"$GITHUB_OUTPUT"
