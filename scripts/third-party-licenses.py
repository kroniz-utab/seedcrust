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
import re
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

# --- licence text check: identical in crustcomp, seedcrust and wincrust ---
# A licence counts as present when one text of the crate holds all phrases of one of its variants.
# Phrases come from the grant or the conditions, never from a title or a name, and are lower case
# with single spaces. Apache-2.0 asks for a copy of the licence, so a short notice is not enough.
BSD = ["redistribution and use in source and binary forms, with or without modification, are "
       "permitted", "redistributions in binary form must reproduce the above copyright notice"]
ISC_END = ["with or without fee is hereby granted, provided that the above copyright notice"]
PHRASES = {
    "0BSD": [["permission to use, copy, modify, and/or distribute this software for any purpose "
              "with or without fee is hereby granted."]],
    "Apache-2.0": [["each contributor hereby grants to you a perpetual, worldwide, non-exclusive",
                    "you may reproduce and distribute copies of the work"]],
    "BSD-2-Clause": [BSD],
    "BSD-3-Clause": [BSD + ["neither the name"]],
    "BSL-1.0": [["to any person or organization obtaining a copy of the software and accompanying "
                 "documentation covered by this license"]],
    "CC0-1.0": [["hereby overtly, fully, permanently, irrevocably and unconditionally waives"]],
    "CDLA-Permissive-2.0": [["a data recipient may use, modify, and share the data made available"]],
    "ISC": [["permission to use, copy, modify, and/or distribute this software"] + ISC_END,
            ["permission to use, copy, modify, and distribute this software"] + ISC_END],
    "LLVM-exception": [["if, as a result of your compiling your source code, portions of this "
                        "software are embedded"]],
    "MIT": [["permission is hereby granted, free of charge, to any person obtaining a copy of "
             "this software"]],
    "Unicode-3.0": [["to any person obtaining a copy of data files and any associated "
                     "documentation"]],
    "Unlicense": [["anyone is free to copy, modify, publish, use, compile, sell, or distribute "
                   "this software"]],
    "Zlib": [["altered source versions must be plainly marked as such"]],
}
# A text with this clause is the 3-clause licence, so an AND of both needs a second text.
EXCLUDES = {"BSD-2-Clause": "neither the name"}


def normalized(body):
    """Lower case, single spaces, without the comment markers some licence files carry."""
    text = re.sub(r"(?m)^[ \t]*(//+|#+|\*|>)", " ", body.decode("utf-8", "replace"))
    return " ".join(text.split()).lower()


def covered(expression, bodies):
    """Whether the texts satisfy an SPDX expression: every AND part and one side of each OR."""
    texts = list(map(normalized, bodies))
    tokens = re.findall(r"[()/]|[^\s()/]+", expression)

    def has(licence):
        excluded = EXCLUDES.get(licence)
        return any(all(p in text for p in variant) and not (excluded and excluded in text)
                   for variant in PHRASES.get(licence, ()) for text in texts)

    def either():
        result = every()
        while tokens and tokens[0] in ("OR", "/"):
            tokens.pop(0)
            result = every() or result
        return result

    def every():
        result = one()
        while tokens and tokens[0] == "AND":
            tokens.pop(0)
            result = one() and result
        return result

    def one():
        token = tokens.pop(0)
        if token == "(":
            result = either()
            tokens.pop(0)
            return result
        result = has(token)
        if tokens and tokens[0] == "WITH":
            tokens.pop(0)
            result = has(tokens.pop(0)) and result
        return result

    return either()
# --- end of the licence text check ---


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
            return b""
        if not body.strip():
            errors.append(f"{title}: empty file {path.name}")
        chunks.append(f"\n{'=' * 78}\n{title}\n{'=' * 78}\n".encode() + body)
        return body

    third_party = [packages[i] for i in seen - set(members)]
    for package in sorted(third_party, key=lambda p: (p["name"], p["version"])):
        name = f"{package['name']} {package['version']}"
        if package["license"] not in ALLOWED:
            errors.append(f"{name}: license {package['license']!r} is not reviewed")
        found = texts(package)
        if not found:
            errors.append(f"{name}: no license file")
        bodies = [add(f"{name} ({package['license']}): {label}", path) for label, path in found]
        if found and package["license"] in ALLOWED and not covered(package["license"], bodies):
            errors.append(f"{name}: the collected files do not hold the text of "
                          f"{package['license']!r}")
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
