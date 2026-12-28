#!/usr/bin/env python3
"""Release license gate: bundle normal dependency licenses and supplied runtime notices.

Copied from scripts/third-party-licenses.py in kroniz-utab/crustcomp.

Usage: third-party-licenses.py [--title <text>] [--root <package>]
                               <cargo-metadata.json> <output> [extra notice file...]
`--root` limits the output to what one workspace package links, for a workspace with several
binaries. The metadata comes from `cargo metadata --locked --filter-platform <target>`.
"""
import argparse
import json
import sys
from pathlib import Path

# Exact expressions that have been reviewed. Review a new one before adding it.
ALLOWED = {
    "(MIT OR Apache-2.0) AND Unicode-3.0", "Apache-2.0", "Apache-2.0 AND ISC", "Apache-2.0 AND MIT",
    "Apache-2.0 OR BSL-1.0", "Apache-2.0 OR ISC OR MIT", "Apache-2.0 OR MIT",
    "Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT", "BSD-3-Clause",
    "BSD-3-Clause AND BSD-2-Clause", "CDLA-Permissive-2.0", "ISC", "MIT", "MIT OR Apache-2.0",
    "MIT OR Apache-2.0 OR Zlib", "MIT/Apache-2.0", "Unicode-3.0", "Unlicense OR MIT",
    "Zlib OR Apache-2.0 OR MIT",
    # Reviewed for the SeedCrust Plugins.
    "0BSD OR MIT OR Apache-2.0", "Apache-2.0 / MIT", "Apache-2.0 OR BSL-1.0 OR MIT",
    "Apache-2.0/MIT", "BSD-2-Clause OR Apache-2.0 OR MIT", "CC0-1.0", "MIT AND BSD-3-Clause",
    "MIT OR Zlib OR Apache-2.0", "Unlicense/MIT", "Zlib",
}
# musl-COPYRIGHT comes from https://musl.libc.org/releases/musl-1.2.6.tar.gz
PREFIXES = ("LICENSE", "LICENCE", "COPYING", "COPYRIGHT", "NOTICE", "UNLICENSE")

def texts(package):
    """(label, path) of every license text for one package."""
    crate = Path(package["manifest_path"]).parent
    # A LICENSES directory (the REUSE layout) names its files after the licence.
    files = {p for p in crate.rglob("*")
             if p.is_file() and p.suffix != ".rs"
             and (p.name.upper().startswith(PREFIXES) or p.parent.name == "LICENSES")}
    # Use zstd's BSD option. Keep its LICENSE and the crate's BSD notices.
    if package["name"] == "zstd-sys" and package["license"] == "BSD-3-Clause AND BSD-2-Clause":
        files.discard(crate / "zstd/COPYING")
    if package.get("license_file"):
        files.add(crate / package["license_file"])
    return [(str(p.relative_to(crate)), p) for p in sorted(files)]


def main(metadata_path, output, extra, title, root):
    metadata = json.loads(Path(metadata_path).read_text())
    packages = {p["id"]: p for p in metadata["packages"]}
    nodes = {n["id"]: n for n in metadata["resolve"]["nodes"]}
    members = metadata["workspace_members"]
    roots = [i for i in members if root in (None, packages[i]["name"])]
    if not roots:
        sys.exit(f"third-party-licenses: no workspace package named {root!r}")
    seen, todo = set(), roots
    while todo:
        node = todo.pop()
        if node not in seen:
            seen.add(node)
            # kind null is a normal dependency; dev and build dependencies are not shipped.
            todo += [d["pkg"] for d in nodes[node]["deps"]
                     if any(k["kind"] is None for k in d["dep_kinds"])]

    chunks, errors = [f"{title}\n".encode()], []

    def add(title, path):
        try:
            body = path.read_bytes()
        except OSError as error:
            errors.append(f"{title}: {error.strerror}: {path.name}")
            return
        if not body.strip():
            errors.append(f"{title}: empty file {path.name}")
        chunks.append(f"\n{'=' * 78}\n{title}\n{'=' * 78}\n".encode() + body)

    third_party = [packages[i] for i in seen - set(members)]
    for package in sorted(third_party, key=lambda p: (p["name"], p["version"])):
        name = f"{package['name']} {package['version']}"
        if package["license"] not in ALLOWED:
            errors.append(f"{name}: license {package['license']!r} is not reviewed")
        found = texts(package)
        if not found:
            errors.append(f"{name}: no license file")
        for label, path in found:
            add(f"{name} ({package['license']}): {label}", path)
    for path in map(Path, extra):
        add(path.name, path)

    if errors:
        sys.exit("\n".join(["third-party-licenses: failed", *errors]))
    Path(output).write_bytes(b"".join(chunks))
    print(f"third-party-licenses: {len(third_party)} crates")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--title", default="Third-party software in this binary")
    parser.add_argument("--root")
    parser.add_argument("metadata")
    parser.add_argument("output")
    parser.add_argument("extra", nargs="*")
    args = parser.parse_intermixed_args()
    main(args.metadata, args.output, args.extra, args.title, args.root)
