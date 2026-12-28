#!/usr/bin/env bash
set -euo pipefail

# Package all SeedCrust Plugins into dist/*.tar.zst and regenerate marketplace.toml.
# Usage: scripts/package-marketplace.sh [--sign-key <ed25519-private-key.pem>] [--archive-base-url <url>] [--output <path>] [--dist-dir <dir>] [--skip-build [--target <triple> --rust-copyright <file>]]
# --skip-build packs binaries built earlier and needs the target and Rust copyright file of that build.
# Whoever packs a prebuilt binary is responsible for passing the file of the same build.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CRUSTCOMP_BIN="${CRUSTCOMP_BIN:-crustcomp}"
SIGN_KEY="${SEEDCRUST_SIGNING_KEY:-}"
ARCHIVE_BASE_URL="${SEEDCRUST_ARCHIVE_BASE_URL:-}"
OUT_MANIFEST="$ROOT_DIR/marketplace.toml"
DIST_DIR="$ROOT_DIR/dist"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"
SKIP_BUILD=0
TARGET=""
RUST_COPYRIGHT=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sign-key)
      SIGN_KEY="${2:?missing path for --sign-key}"
      shift 2
      ;;
    --sign-key=*)
      SIGN_KEY="${1#*=}"
      shift
      ;;
    --archive-base-url)
      ARCHIVE_BASE_URL="${2:?missing URL for --archive-base-url}"
      shift 2
      ;;
    --archive-base-url=*)
      ARCHIVE_BASE_URL="${1#*=}"
      shift
      ;;
    --output)
      OUT_MANIFEST="${2:?missing path for --output}"
      shift 2
      ;;
    --output=*)
      OUT_MANIFEST="${1#*=}"
      shift
      ;;
    --dist-dir)
      DIST_DIR="${2:?missing path for --dist-dir}"
      shift 2
      ;;
    --dist-dir=*)
      DIST_DIR="${1#*=}"
      shift
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --target)
      TARGET="${2:?missing triple for --target}"
      shift 2
      ;;
    --target=*)
      TARGET="${1#*=}"
      shift
      ;;
    --rust-copyright)
      RUST_COPYRIGHT="${2:?missing path for --rust-copyright}"
      shift 2
      ;;
    --rust-copyright=*)
      RUST_COPYRIGHT="${1#*=}"
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--sign-key <ed25519-private-key.pem>] [--archive-base-url <url>] [--output <path>] [--dist-dir <dir>] [--skip-build [--target <triple> --rust-copyright <file>]]"
      echo "Whoever packs a prebuilt binary is responsible for passing the file of the same build."
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

# Refuses a binary that is not what $2 says, so that the notices match what was linked. Reads the
# ELF program headers: the loader path, or for a static binary the ABI note that only glibc leaves.
check_target() {
  python3 -I - "$1" "$2" <<'PY'
import struct, sys

path, target = sys.argv[1:]
with open(path, "rb") as f:
    data = f.read()
if data[:6] != b"\x7fELF\x02\x01":
    sys.exit(f"{path}: not a 64-bit little-endian ELF file, so its target cannot be determined")
arch = {62: "x86_64", 183: "aarch64"}.get(struct.unpack_from("<H", data, 18)[0])
headers = struct.unpack_from("<Q", data, 32)[0]
size, count = struct.unpack_from("<HH", data, 54)
loader, glibc_note = b"", False
for i in range(count):
    kind, _, offset = struct.unpack_from("<IIQ", data, headers + i * size)
    length = struct.unpack_from("<Q", data, headers + i * size + 32)[0]
    segment = data[offset:offset + length]
    if kind == 3:  # PT_INTERP
        loader = segment
    elif kind == 4:  # PT_NOTE: NT_GNU_ABI_TAG
        glibc_note |= struct.pack("<III4s", 4, 16, 1, b"GNU\0") in segment
if loader:
    libc = "musl" if b"ld-musl" in loader else "gnu"
else:
    libc = "gnu" if glibc_note else "musl"
if arch is None or not (target.startswith(f"{arch}-") and target.endswith(f"-linux-{libc}")):
    sys.exit(f"{path}: this is a {arch} {libc} binary, not a {target} one")
PY
}

if [[ -n "$ARCHIVE_BASE_URL" ]]; then
  while [[ "$ARCHIVE_BASE_URL" == */ ]]; do
    ARCHIVE_BASE_URL="${ARCHIVE_BASE_URL%/}"
  done
  if [[ ! "$ARCHIVE_BASE_URL" =~ ^https?://[^/]+ ]]; then
    echo "invalid --archive-base-url '$ARCHIVE_BASE_URL': expected http:// or https:// base URL" >&2
    exit 1
  fi
fi

PLUGINS=("seedcrust" "crustarc" "crust-watcher" "crust-fdsnws")

# The notices must be those of the build that made the binary. Only a build made here tells them.
if [[ "$SKIP_BUILD" -eq 1 ]]; then
  [[ -n "$TARGET" && -n "$RUST_COPYRIGHT" ]] || {
    echo "--skip-build packs binaries built elsewhere: pass --target <triple> and --rust-copyright <COPYRIGHT-library.html> of that build" >&2
    exit 1
  }
else
  [[ -z "$TARGET$RUST_COPYRIGHT" ]] || {
    echo "--target and --rust-copyright are only for a prebuilt binary" >&2
    exit 1
  }
  TARGET="$(rustc -vV | sed -n 's/^host: //p')"
  RUST_COPYRIGHT="$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html"
fi
[[ -f "$RUST_COPYRIGHT" ]] || {
  echo "no such file: $RUST_COPYRIGHT" >&2
  exit 1
}
# The real document is over a megabyte.
if ! grep -qF '<title>Copyright notices for The Rust Standard Library</title>' "$RUST_COPYRIGHT" ||
  (($(stat -c%s "$RUST_COPYRIGHT") < 100000)); then
  echo "$RUST_COPYRIGHT is not the Rust standard library copyright document (COPYRIGHT-library.html)" >&2
  exit 1
fi
runtime_notices=("$RUST_COPYRIGHT")
if [[ "$TARGET" == *-musl* ]]; then
  runtime_notices+=(scripts/licenses/musl-COPYRIGHT)
fi
# Cargo puts a --target build in target/<triple>/release.
BIN_DIR="$TARGET_DIR/release"
if [[ "$SKIP_BUILD" -eq 1 && -d "$TARGET_DIR/$TARGET/release" ]]; then
  BIN_DIR="$TARGET_DIR/$TARGET/release"
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
  cargo build --release -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws
fi

mkdir -p "$DIST_DIR" "$(dirname "$OUT_MANIFEST")"
STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "$STAGE_DIR"' EXIT

# What each archive's THIRD-PARTY-LICENSES.txt is made from.
cargo metadata --locked --format-version 1 --filter-platform "$TARGET" > "$STAGE_DIR/metadata.json"

PUBLIC_KEY_HEX=""
if [[ -n "$SIGN_KEY" ]]; then
  PUBLIC_KEY_HEX="$(openssl pkey -in "$SIGN_KEY" -pubout -outform DER | tail -c 32 | od -An -tx1 -v | tr -d ' \n')"
fi

ENTRIES_JSON="$STAGE_DIR/entries.json"
printf '[]' > "$ENTRIES_JSON"

for plugin in "${PLUGINS[@]}"; do
  src_bin="$BIN_DIR/$plugin"
  if [[ ! -f "$src_bin" ]]; then
    echo "missing release binary: $src_bin" >&2
    exit 1
  fi

  check_target "$src_bin" "$TARGET"

  stripped_bin="$STAGE_DIR/$plugin"
  cp "$src_bin" "$stripped_bin"
  strip "$stripped_bin"
  stripped_bytes="$(stat -c%s "$stripped_bin")"

  version="$(python3 -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["version"])' "$ROOT_DIR/plugins/$plugin/plugin.toml")"
  archive_filename="${plugin}-${version}.tar.zst"
  archive_rel="dist/${archive_filename}"
  archive_abs="$DIST_DIR/${archive_filename}"
  if [[ -n "$ARCHIVE_BASE_URL" ]]; then
    archive_ref="${ARCHIVE_BASE_URL}/${archive_filename}"
  else
    archive_ref="$archive_rel"
  fi

  third_party="$STAGE_DIR/$plugin-THIRD-PARTY-LICENSES.txt"
  python3 -I scripts/third-party-licenses.py --root "$plugin" \
    --title "Third-party software in the $plugin binary" \
    "$STAGE_DIR/metadata.json" "$third_party" "${runtime_notices[@]}"

  "$CRUSTCOMP_BIN" plugin pack "$ROOT_DIR/plugins/$plugin" --bin "$stripped_bin" --out "$archive_abs" \
    --license "$ROOT_DIR/LICENSE" --notice "$ROOT_DIR/NOTICE" --third-party-licenses "$third_party"
  for file in LICENSE NOTICE THIRD-PARTY-LICENSES.txt; do
    if ! tar --zstd -xOf "$archive_abs" "$file" | grep '[^[:space:]]' >/dev/null; then
      echo "$archive_abs: $file is missing or empty" >&2
      exit 1
    fi
  done
  sha256="$(sha256sum "$archive_abs" | awk '{print $1}')"

  sig_hex=""
  if [[ -n "$SIGN_KEY" ]]; then
    sig_hex="$(openssl pkeyutl -sign -rawin -inkey "$SIGN_KEY" -in "$archive_abs" | od -An -tx1 -v | tr -d ' \n')"
  fi

  printf '  %s: stripped=%s bytes archive=%s sha256=%s\n' "$plugin" "$stripped_bytes" "$archive_ref" "$sha256"

  python3 - "$ENTRIES_JSON" "$ROOT_DIR/plugins/$plugin/plugin.toml" "$archive_ref" "$sha256" "$sig_hex" <<'PY'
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

python3 - "$ENTRIES_JSON" "$OUT_MANIFEST" "$PUBLIC_KEY_HEX" <<'PY'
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

python3 - "$ROOT_DIR" "$DIST_DIR" "$OUT_MANIFEST" "$ARCHIVE_BASE_URL" "$STAGE_DIR" "${PLUGINS[@]}" <<'PY'
import hashlib, os, subprocess, sys, tomllib

root_dir, dist_dir, mkt_path, archive_base_url, stage_dir, *expected_plugins = sys.argv[1:]
with open(mkt_path, "rb") as f:
    catalog = tomllib.load(f)

mkt_meta = catalog.get("marketplace", {})
assert mkt_meta.get("name") == "seedcrust", "unexpected marketplace name"
plugins_by_name = {p["name"]: p for p in catalog.get("plugins", [])}
assert set(plugins_by_name.keys()) == set(expected_plugins), (
    f"plugin mismatch: {sorted(plugins_by_name.keys())} != {sorted(expected_plugins)}"
)

pub_hex = mkt_meta.get("public_key")
pub_der = None
if pub_hex is not None:
    assert len(pub_hex) == 64, f"invalid public_key length: {len(pub_hex)}"
    pub_der = os.path.join(stage_dir, "pub.der")
    with open(pub_der, "wb") as pf:
        pf.write(bytes.fromhex("302a300506032b6570032100" + pub_hex))

for name in expected_plugins:
    entry = plugins_by_name[name]
    manifest_path = os.path.join(root_dir, "plugins", name, "plugin.toml")
    with open(manifest_path, "rb") as f:
        manifest = tomllib.load(f)
    for key in ("version", "crustcomp_api", "ipc_proto", "os", "arch"):
        assert entry[key] == manifest[key], f"{key} mismatch for {name}: {entry[key]} != {manifest[key]}"
    assert entry.get("dependencies", []) == manifest.get("dependencies", []), (
        f"dependencies mismatch for {name}"
    )

    expected_filename = f"{name}-{manifest['version']}.tar.zst"
    if entry["archive"].startswith(("http://", "https://")):
        assert archive_base_url, f"unexpected absolute archive URL without --archive-base-url: {entry['archive']}"
        expected_archive = f"{archive_base_url}/{expected_filename}"
    else:
        assert not archive_base_url, f"expected --archive-base-url prefix for {name}: {entry['archive']}"
        expected_archive = f"dist/{expected_filename}"
    assert entry["archive"] == expected_archive, (
        f"unexpected archive entry for {name}: {entry['archive']} != {expected_archive}"
    )

    local_archive = os.path.join(dist_dir, expected_filename)
    assert os.path.isfile(local_archive), f"missing archive: {local_archive}"
    with open(local_archive, "rb") as af:
        digest = hashlib.sha256(af.read()).hexdigest()
    assert entry["sha256"] == digest, f"sha256 mismatch for {name}: {entry['sha256']} != {digest}"

    if pub_der is not None:
        sig_hex = entry.get("signature")
        assert sig_hex and len(sig_hex) == 128, f"missing or invalid signature length for {name}"
        sig_bin = os.path.join(stage_dir, f"{name}.sig")
        with open(sig_bin, "wb") as sf:
            sf.write(bytes.fromhex(sig_hex))
        subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-verify",
                "-pubin",
                "-keyform",
                "DER",
                "-inkey",
                pub_der,
                "-rawin",
                "-in",
                local_archive,
                "-sigfile",
                sig_bin,
            ],
            check=True,
            capture_output=True,
        )

bundles = catalog.get("bundles", {})
expected_bundles = {
    "acquisition": ["seedcrust", "crustarc", "crust-watcher"],
    "webservices": ["crust-fdsnws"],
    "full": ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"],
}
assert bundles == expected_bundles, (
    f"bundle mismatch: {bundles} != {expected_bundles}"
)
sig_note = ", Ed25519 signatures verified" if pub_der is not None else ""
print(f"Verified {mkt_path}: {len(expected_plugins)} plugins, {len(expected_bundles)} bundles, SHA-256 digests valid{sig_note}.")
PY

echo "Updated $OUT_MANIFEST"
