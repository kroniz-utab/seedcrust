#!/usr/bin/env bash
set -euo pipefail

# Package all SeedCrust Plugins into dist/*.tar.zst and regenerate marketplace.toml.
# Usage: scripts/package-marketplace.sh [--sign-key <ed25519-private-key.pem>] [--skip-build]

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CRUSTCOMP_BIN="${CRUSTCOMP_BIN:-crustcomp}"
SIGN_KEY="${SEEDCRUST_SIGNING_KEY:-}"
SKIP_BUILD=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sign-key)
      SIGN_KEY="${2:?missing path for --sign-key}"
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--sign-key <ed25519-private-key.pem>] [--skip-build]"
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

PLUGINS=("seedcrust" "crustarc" "crust-watcher" "crust-fdsnws")

if [[ "$SKIP_BUILD" -eq 0 ]]; then
  cargo build --release -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
fi

mkdir -p "$ROOT_DIR/dist"
STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "$STAGE_DIR"' EXIT

PUBLIC_KEY_HEX=""
if [[ -n "$SIGN_KEY" ]]; then
  PUBLIC_KEY_HEX="$(openssl pkey -in "$SIGN_KEY" -pubout -outform DER | tail -c 32 | od -An -tx1 -v | tr -d ' \n')"
fi

ENTRIES_JSON="$STAGE_DIR/entries.json"
printf '[]' > "$ENTRIES_JSON"

for plugin in "${PLUGINS[@]}"; do
  src_bin="$ROOT_DIR/target/release/$plugin"
  if [[ ! -f "$src_bin" ]]; then
    echo "missing release binary: $src_bin" >&2
    exit 1
  fi

  stripped_bin="$STAGE_DIR/$plugin"
  cp "$src_bin" "$stripped_bin"
  strip "$stripped_bin"
  stripped_bytes="$(stat -c%s "$stripped_bin")"

  version="$(python3 -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["version"])' "$ROOT_DIR/plugins/$plugin/plugin.toml")"
  archive_rel="dist/${plugin}-${version}.tar.zst"
  archive_abs="$ROOT_DIR/$archive_rel"

  "$CRUSTCOMP_BIN" plugin pack "$ROOT_DIR/plugins/$plugin" --bin "$stripped_bin" --out "$archive_abs"
  sha256="$(sha256sum "$archive_abs" | awk '{print $1}')"

  sig_hex=""
  if [[ -n "$SIGN_KEY" ]]; then
    sig_hex="$(openssl pkeyutl -sign -rawin -inkey "$SIGN_KEY" -in "$archive_abs" | od -An -tx1 -v | tr -d ' \n')"
  fi

  printf '  %s: stripped=%s bytes archive=%s sha256=%s\n' "$plugin" "$stripped_bytes" "$archive_rel" "$sha256"

  python3 - "$ENTRIES_JSON" "$ROOT_DIR/plugins/$plugin/plugin.toml" "$archive_rel" "$sha256" "$sig_hex" <<'PY'
import json, sys, tomllib

entries_path, manifest_path, archive_rel, sha256, sig_hex = sys.argv[1:6]
with open(manifest_path, "rb") as f:
    m = tomllib.load(f)
with open(entries_path, "r") as f:
    entries = json.load(f)

entry = {
    "name": m["name"],
    "version": m["version"],
    "description": m.get("description", ""),
    "archive": archive_rel,
    "sha256": sha256,
    "signature": sig_hex or None,
    "crustcomp_api": m["crustcomp_api"],
    "ipc_proto": m["ipc_proto"],
    "os": m["os"],
    "arch": m["arch"],
    "dependencies": m.get("dependencies", []),
}
entries.append(entry)
with open(entries_path, "w") as f:
    json.dump(entries, f)
PY
done

python3 - "$ENTRIES_JSON" "$ROOT_DIR/marketplace.toml" "$PUBLIC_KEY_HEX" <<'PY'
import json, sys

entries_path, out_path, pub_hex = sys.argv[1:4]
with open(entries_path, "r") as f:
    entries = json.load(f)

def q(s: str) -> str:
    return json.dumps(s)

lines = [
    "[marketplace]",
    'name = "seedcrust"',
    'description = "SeedCrust multi-plugin Marketplace for seismic waveform acquisition, archiving, latency monitoring, and FDSN web services"',
]
if pub_hex:
    lines.append(f"public_key = {q(pub_hex)}")

for e in entries:
    lines.append("")
    lines.append("[[plugins]]")
    lines.append(f'name = {q(e["name"])}')
    lines.append(f'version = {q(e["version"])}')
    if e["description"]:
        lines.append(f'description = {q(e["description"])}')
    lines.append(f'archive = {q(e["archive"])}')
    lines.append(f'sha256 = {q(e["sha256"])}')
    if e["signature"]:
        lines.append(f'signature = {q(e["signature"])}')
    lines.append(f'crustcomp_api = {q(e["crustcomp_api"])}')
    lines.append(f'ipc_proto = {q(e["ipc_proto"])}')
    lines.append(f'os = {q(e["os"])}')
    lines.append(f'arch = {q(e["arch"])}')
    deps = ", ".join(q(d) for d in e["dependencies"])
    lines.append(f"dependencies = [{deps}]")

lines.extend([
    "",
    "[bundles]",
    'acquisition = ["seedcrust", "crustarc", "crust-watcher"]',
    'webservices = ["crust-fdsnws"]',
    'full = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"]',
    "",
])

tmp_path = out_path + ".tmp"
with open(tmp_path, "w") as f:
    f.write("\n".join(lines))
import os
os.replace(tmp_path, out_path)
PY

python3 - "$ROOT_DIR" "$ROOT_DIR/marketplace.toml" "${PLUGINS[@]}" <<'PY'
import hashlib, os, sys, tomllib

root_dir, mkt_path, *expected_plugins = sys.argv[1:]
with open(mkt_path, "rb") as f:
    catalog = tomllib.load(f)

plugins_by_name = {p["name"]: p for p in catalog.get("plugins", [])}
assert set(plugins_by_name.keys()) == set(expected_plugins), (
    f"plugin mismatch: {sorted(plugins_by_name.keys())} != {sorted(expected_plugins)}"
)

for name in expected_plugins:
    entry = plugins_by_name[name]
    manifest_path = os.path.join(root_dir, "plugins", name, "plugin.toml")
    with open(manifest_path, "rb") as f:
        manifest = tomllib.load(f)
    assert entry["version"] == manifest["version"], (
        f"version mismatch for {name}: {entry['version']} != {manifest['version']}"
    )
    archive_path = os.path.join(root_dir, entry["archive"])
    assert os.path.isfile(archive_path), f"missing archive: {archive_path}"
    with open(archive_path, "rb") as af:
        digest = hashlib.sha256(af.read()).hexdigest()
    assert entry["sha256"] == digest, (
        f"sha256 mismatch for {name}: {entry['sha256']} != {digest}"
    )

bundles = catalog.get("bundles", {})
expected_bundles = {
    "acquisition": ["seedcrust", "crustarc", "crust-watcher"],
    "webservices": ["crust-fdsnws"],
    "full": ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"],
}
for bname, members in expected_bundles.items():
    assert bundles.get(bname) == members, (
        f"bundle '{bname}' mismatch: {bundles.get(bname)} != {members}"
    )

print("Verified marketplace.toml: 4 plugins, 3 bundles, all archives and SHA-256 digests valid.")
PY

echo "Updated $ROOT_DIR/marketplace.toml"
